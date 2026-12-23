package queue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// enginePoolSize is enough for one claim, one flush of results and one
// heartbeat at the same time.
const enginePoolSize = 3

// cancelGrace is how long handlers get to return after a shutdown cancels them.
const cancelGrace = time.Second

// maxHeld limits, as a multiple of Concurrency, the jobs a worker holds: those
// running and those finished whose results are not in the database yet. Handlers can be faster than the writes,
// and every unwritten result is a job that runs again if the worker dies.
const maxHeld = 4

const maxErrorLen = 2000

// connectTimeout is for each host of a database URL that does not set its own
// connect_timeout. The pool's default of two minutes is longer than any lease.
const connectTimeout = 5 * time.Second

var errShutdown = errors.New("queue: worker is shutting down")

// Worker claims jobs and runs their handlers.
type Worker struct {
	pool     *pgxpool.Pool
	db       *pgxpool.Pool // the worker's own connections, opened by Run
	cfg      WorkerConfig
	handlers map[string]Handler
	kinds    []string
	started  atomic.Bool

	wake       chan struct{} // jobs may be available
	slotFreed  chan struct{} // a handler returned or its result was written
	resultsIn  chan struct{} // results has something new
	handlersWG sync.WaitGroup

	mu      sync.Mutex
	active  int // handlers running
	runs    map[runKey]*run
	results []*run
}

// runKey includes the attempt because a worker that lost a job may claim it
// again while the handler of the lost attempt is still running.
type runKey struct {
	id      int64
	attempt int
}

// run is one attempt held by this worker, from its claim until the database has
// recorded (or refused) the result.
type run struct {
	job     *Job
	ctx     context.Context
	cancel  context.CancelCauseFunc
	started time.Time

	// Guarded by Worker.mu.
	// By the local monotonic clock. Later than the real one only while the row
	// is locked, which keeps the reaper off.
	leaseEnd time.Time
	expiry   *time.Timer
	settled  bool // a heartbeat found the job lost or completed; stop renewing
	result   *result
}

// NewWorker returns a worker that does nothing until Run. The pool's
// configuration is used to open a few connections (up to four) that belong to
// the worker, so handlers that use up the pool cannot make it lose its leases.
func NewWorker(pool *pgxpool.Pool, cfg WorkerConfig) *Worker {
	if cfg.ID == "" {
		host, _ := os.Hostname()
		cfg.ID = fmt.Sprintf("%s-%d-%08x", host, os.Getpid(), rand.Uint32())
	}
	if len(cfg.Queues) == 0 {
		cfg.Queues = []string{DefaultQueue}
	}
	cfg.Queues = slices.Compact(slices.Sorted(slices.Values(cfg.Queues)))
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 10
	}
	setDefault := func(d *time.Duration, def time.Duration) {
		if *d <= 0 {
			*d = def
		}
	}
	setDefault(&cfg.Lease, 30*time.Second)
	setDefault(&cfg.PollInterval, 500*time.Millisecond)
	setDefault(&cfg.ReapInterval, min(cfg.Lease/2, 5*time.Second))
	setDefault(&cfg.BackoffBase, time.Second)
	setDefault(&cfg.BackoffMax, 5*time.Minute)
	setDefault(&cfg.DrainTimeout, 20*time.Second)
	if cfg.Metrics == nil {
		cfg.Metrics = noMetrics{}
	}
	if cfg.OnError == nil {
		cfg.OnError = func(err error) { slog.Error("job queue worker", "worker", cfg.ID, "error", err) }
	}
	return &Worker{
		pool: pool, cfg: cfg,
		handlers:  map[string]Handler{},
		wake:      make(chan struct{}, 1),
		slotFreed: make(chan struct{}, 1),
		resultsIn: make(chan struct{}, 1),
		runs:      map[runKey]*run{},
	}
}

type noMetrics struct{}

func (noMetrics) JobFinished(_, _, _ string, _ time.Duration) {}
func (noMetrics) JobClaimed(_, _ string, _ time.Duration)     {}
func (noMetrics) JobsReaped(_, _ int)                         {}

// Handle registers the handler for a kind. Call it before Run. Jobs of a kind
// without a handler are left for other workers.
func (w *Worker) Handle(kind string, h Handler) {
	if w.started.Load() {
		panic("queue: Handle called after Run")
	}
	if _, ok := w.handlers[kind]; !ok {
		w.kinds = append(w.kinds, kind)
	}
	w.handlers[kind] = h
}

// Run works until ctx is cancelled, then shuts down gracefully and returns nil:
// it stops claiming, gives running handlers DrainTimeout to finish, cancels the
// rest, and makes the jobs they did not finish available to other workers. If a
// handler left a transaction open after CompleteTx, Run waits one more Lease for it.
// Being stopped this way does not count against a job's MaxAttempts: its
// attempt number has been used, so its max_attempts goes up by one.
//
// Database outages are reported to OnError and waited out. A Worker runs once.
func (w *Worker) Run(ctx context.Context) error {
	if len(w.handlers) == 0 {
		return fmt.Errorf("%w: worker has no handlers", ErrInvalid)
	}
	if !w.started.CompareAndSwap(false, true) {
		return fmt.Errorf("%w: worker has already run", ErrInvalid)
	}
	db, err := w.connect(ctx)
	if err != nil {
		return fmt.Errorf("queue: worker: %w", err)
	}
	defer db.Close()
	w.db = db

	// Heartbeats and results must go on after ctx, until the drain is over.
	bg, stop := context.WithCancel(context.WithoutCancel(ctx))
	drained := make(chan struct{})
	var results, loops sync.WaitGroup
	results.Go(func() { w.resultLoop(bg, drained) })
	loops.Go(func() { w.heartbeatLoop(bg) })
	loops.Go(func() { w.reapLoop(ctx) })
	loops.Go(func() { w.scheduleLoop(ctx) })
	loops.Go(func() { w.listenLoop(ctx) })

	w.claimLoop(ctx, bg)
	w.drain()
	close(drained)
	results.Wait()
	stop()
	loops.Wait()
	return nil
}

// engineSettings pin the plans of the worker's statements. All of them reach
// jobs through an index, a few rows at a time, but a plan made and cached while
// the table was empty might not, and would go on reading the whole table after
// a backlog has built up. Generic plans also have costs high enough to set off
// JIT compilation, which takes far longer than the statements do.
const engineSettings = `SET enable_seqscan = off; SET enable_bitmapscan = off; SET enable_hashjoin = off;
	SET enable_mergejoin = off; SET jit = off; SET plan_cache_mode = force_generic_plan`

func (w *Worker) connect(ctx context.Context) (*pgxpool.Pool, error) {
	cfg := w.pool.Config()
	cfg.MaxConns, cfg.MinConns, cfg.MinIdleConns = enginePoolSize, 0, 0
	forgetDeadHosts(cfg)
	afterConnect := cfg.AfterConnect
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if afterConnect != nil {
			if err := afterConnect(ctx, conn); err != nil {
				return err
			}
		}
		ctx, cancel := context.WithTimeout(ctx, w.statementTimeout())
		defer cancel()
		_, err := conn.Exec(ctx, engineSettings)
		return err
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

// forgetDeadHosts makes a pool recover quickly from a host that vanished without
// closing its connections. After a statement times out, pgx says goodbye to the
// server for up to 15 seconds, and the connection takes up its place in the pool
// meanwhile. With a pool as small as the worker's that is an outage.
func forgetDeadHosts(cfg *pgxpool.Config) {
	if cfg.ConnConfig.ConnectTimeout <= 0 {
		cfg.ConnConfig.ConnectTimeout = connectTimeout
	}
	timeout, dial, beforeClose := cfg.ConnConfig.ConnectTimeout, cfg.ConnConfig.DialFunc, cfg.BeforeClose
	// Part of the goodbye is a cancel request, dialled without ConnectTimeout.
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return dial(ctx, network, addr)
	}
	cfg.BeforeClose = func(conn *pgx.Conn) {
		if beforeClose != nil {
			beforeClose(conn)
		}
		if conn.IsClosed() { // given up already: do not wait for the server to agree
			_ = conn.PgConn().Conn().Close()
		}
	}
}

// statementTimeout bounds statements that may be sent to a server that is no
// longer there. TCP alone would wait for a quarter of an hour.
func (w *Worker) statementTimeout() time.Duration { return max(w.cfg.Lease/2, time.Second) }

// drain returns when every run has a result, asking for the release of those
// whose handlers would not stop.
func (w *Worker) drain() {
	returned := make(chan struct{})
	go func() {
		w.handlersWG.Wait()
		close(returned)
	}()
	select {
	case <-returned:
		return
	case <-time.After(w.cfg.DrainTimeout):
	}
	for _, r := range w.unfinished() {
		r.cancel(errShutdown)
	}
	select {
	case <-returned:
		return
	case <-time.After(cancelGrace):
	}
	for _, r := range w.unfinished() {
		w.finish(r, result{op: opRelease})
	}
}

func (w *Worker) unfinished() []*run {
	w.mu.Lock()
	defer w.mu.Unlock()
	var rs []*run
	for _, r := range w.runs {
		if r.result == nil {
			rs = append(rs, r)
		}
	}
	return rs
}

// every calls f now and then at each interval until ctx is done, reporting
// errors. After an error it tries again sooner, which matters most to heartbeats.
func (w *Worker) every(ctx context.Context, interval time.Duration, f func() error) {
	for failures := 0; ctx.Err() == nil; {
		if err := f(); err == nil {
			failures = 0
			sleep(ctx, interval)
		} else if ctx.Err() == nil {
			w.cfg.OnError(err)
			sleep(ctx, min(interval, retryDelay(failures)))
			failures++
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// claimLoop claims whenever there are free slots and reason to think there is
// work: the last claim was filled, a notification came, or the poll is due.
// Claims run under bg, because cancelling one midway could leave jobs claimed
// that nobody knows about.
func (w *Worker) claimLoop(ctx, bg context.Context) {
	poll := time.NewTimer(w.cfg.PollInterval)
	defer poll.Stop()
	mayHaveWork, failures := true, 0
	for ctx.Err() == nil {
		w.mu.Lock()
		free := min(w.cfg.Concurrency-w.active, w.cfg.Concurrency*maxHeld-len(w.runs))
		w.mu.Unlock()
		if mayHaveWork && free > 0 {
			sent := time.Now()
			jobs, err := w.claim(bg, free)
			if err != nil {
				w.cfg.OnError(fmt.Errorf("queue: claim: %w", err))
				sleep(ctx, retryDelay(failures))
				failures++
				continue
			}
			failures = 0
			for _, j := range jobs {
				w.start(ctx, bg, j, sent.Add(w.cfg.Lease))
			}
			mayHaveWork = len(jobs) == free
			poll.Reset(w.cfg.PollInterval)
			continue
		}
		select {
		case <-ctx.Done():
		case <-w.slotFreed:
		case <-w.wake:
			mayHaveWork = true
		case <-poll.C:
			mayHaveWork = true
		}
	}
}

// retryDelay spaces out attempts to reach a database that is failing.
func retryDelay(failures int) time.Duration {
	return min(50*time.Millisecond<<min(failures, 10), 2*time.Second)
}

// claimSQL takes jobs in order of priority over all queues, then run_at within
// a queue. Queues whose best jobs have the same priority are taken in random
// order, so that none is starved by another's backlog.
//
// levels steps through the distinct priorities of each queue by index. Given a
// fixed queue and priority, due jobs are one contiguous range of jobs_claim, so
// a million jobs scheduled for later cost a claim nothing. lv is sorted before
// the join as well as after, which spares the planner a sort of the joined rows:
// that would lock rows of every level instead of stopping at the limit.
//
// picked is MATERIALIZED because the planner may otherwise run it more than
// once and lock more rows than the limit. A row that changed after the
// statement's snapshot is locked in its newest version and the conditions are
// checked again on that.
const claimSQL = `
WITH RECURSIVE levels AS (
	SELECT q.queue, (SELECT j.priority FROM jobs j WHERE j.state = 'available' AND j.queue = q.queue
		ORDER BY j.priority DESC LIMIT 1) AS priority
	FROM unnest($1::text[]) q(queue)
	UNION ALL
	SELECT l.queue, (SELECT j.priority FROM jobs j WHERE j.state = 'available' AND j.queue = l.queue
		AND j.priority < l.priority ORDER BY j.priority DESC LIMIT 1)
	FROM levels l WHERE l.priority IS NOT NULL
), picked AS MATERIALIZED (
	SELECT due.id FROM (
		SELECT queue, priority, random() AS tiebreak FROM levels WHERE priority IS NOT NULL
		ORDER BY priority DESC, tiebreak
	) lv CROSS JOIN LATERAL (
		SELECT j.id FROM jobs j
		WHERE j.state = 'available' AND j.queue = lv.queue AND j.priority = lv.priority
			AND j.run_at <= now() AND j.kind = ANY($2::text[])
		ORDER BY j.run_at, j.id LIMIT $3 FOR UPDATE SKIP LOCKED
	) due
	ORDER BY lv.priority DESC, lv.tiebreak LIMIT $3
)
UPDATE jobs j SET state = 'running', attempt = j.attempt + 1, worker_id = $4, started_at = now(),
	lease_expires_at = now() + $5 * interval '1 second'
FROM picked WHERE j.id = picked.id
RETURNING ` + jobColumns

func (w *Worker) claim(ctx context.Context, limit int) ([]JobRow, error) {
	ctx, cancel := context.WithTimeout(ctx, w.cfg.Lease/2)
	defer cancel()
	rows, err := w.db.Query(ctx, claimSQL, w.cfg.Queues, w.kinds, limit, w.cfg.ID, w.cfg.Lease.Seconds())
	if err != nil {
		return nil, err
	}
	jobs, err := pgx.CollectRows(rows, scanJob)
	slices.SortFunc(jobs, func(a, b JobRow) int {
		return cmp.Or(cmp.Compare(b.Priority, a.Priority), a.RunAt.Compare(b.RunAt), cmp.Compare(a.ID, b.ID))
	})
	return jobs, err
}

// start runs the handler for a claimed job, or gives the job straight back if
// the worker was told to stop while claiming it.
func (w *Worker) start(ctx, bg context.Context, row JobRow, leaseEnd time.Time) {
	r := &run{job: &Job{JobRow: row}, started: time.Now(), leaseEnd: leaseEnd}
	r.ctx, r.cancel = context.WithCancelCause(bg)
	r.expiry = time.AfterFunc(time.Until(leaseEnd), func() { r.cancel(ErrLeaseLost) })

	stopping := ctx.Err() != nil
	w.mu.Lock()
	w.runs[r.key()] = r
	if !stopping {
		w.active++
	}
	w.mu.Unlock()
	w.cfg.Metrics.JobClaimed(row.Queue, row.Kind, max(0, row.StartedAt.Sub(row.RunAt)))
	if stopping {
		w.finish(r, result{op: opRelease})
		return
	}
	w.handlersWG.Go(func() {
		// Deferred, because a handler that calls runtime.Goexit ends this goroutine.
		res := result{op: opFail, err: "handler exited its goroutine"}
		defer func() {
			w.finish(r, res)
			w.mu.Lock()
			w.active--
			w.mu.Unlock()
			signal(w.slotFreed)
		}()
		res = r.handle(w.handlers[row.Kind])
	})
}

func (w *Worker) serves(queue string) bool {
	_, ok := slices.BinarySearch(w.cfg.Queues, queue)
	return ok
}

func (r *run) key() runKey { return runKey{r.job.ID, r.job.Attempt} }

// handle calls h and decides what its return value means for the job.
func (r *run) handle(h Handler) (res result) {
	defer func() {
		if p := recover(); p != nil {
			res = result{op: opFail, err: errorText(fmt.Sprintf("panic: %v\n%s", p, debug.Stack()))}
		}
	}()
	err := h(r.ctx, r.job)
	switch _, permanent := errors.AsType[*permanentError](err); {
	case err == nil && r.job.usedTx.Load():
		// If that transaction committed, the job is no longer running and this
		// changes nothing. If not, its effects are gone and must be redone.
		return result{op: opFail, err: "handler returned nil, but the transaction it completed the job in was not committed"}
	case err == nil:
		return result{op: opComplete}
	case permanent:
		return result{op: opKill, err: errorText(err.Error())}
	case context.Cause(r.ctx) == errShutdown:
		return result{op: opRelease}
	default:
		return result{op: opFail, err: errorText(err.Error())}
	}
}

// errorText makes s fit for a text column.
func errorText(s string) string {
	s = strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
	if len(s) > maxErrorLen {
		cut := maxErrorLen
		for !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut] + "..."
	}
	return s
}

// Job is the attempt a handler is working on.
type Job struct {
	JobRow
	usedTx atomic.Bool
}

// CompleteTx completes the job as part of tx, so that the handler's effects
// written in tx and the completion happen together or not at all. It returns
// ErrLeaseLost if the job no longer belongs to this attempt; the caller must
// then roll back. After committing, return nil. If tx did not commit the job is
// retried, whatever the handler returns, unless it is Permanent.
//
// Use a READ COMMITTED transaction. Under stricter levels a heartbeat during
// the transaction makes CompleteTx fail with a serialization error.
func (j *Job) CompleteTx(ctx context.Context, tx Tx) error {
	j.usedTx.Store(true)
	tag, err := tx.Exec(ctx, `UPDATE jobs SET state = 'completed', finished_at = now(), lease_expires_at = NULL
		WHERE id = $1 AND state = 'running' AND attempt = $2`, j.ID, j.Attempt)
	if err != nil {
		return fmt.Errorf("queue: complete: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent wraps an error to say that retrying cannot help: the job goes
// straight to dead. Permanent(nil) is nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}
