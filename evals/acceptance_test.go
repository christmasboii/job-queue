// Package evals holds black-box acceptance evals for the queue. They use only
// the public API and the documented columns of the jobs and schedules tables,
// and try to break the guarantees in DESIGN.md. See README.md for the list.
package evals

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/christmasboii/job-queue/queue"
)

const childEnv = "JOB_QUEUE_EVAL_WORKER"

func TestMain(m *testing.M) {
	if spec := os.Getenv(childEnv); spec != "" {
		os.Exit(childMain(spec))
	}
	os.Exit(m.Run())
}

// ---------------------------------------------------------------------------
// Handlers, shared by in-process workers and worker processes.

type payload struct {
	Amount  int64 `json:"amount,omitempty"`
	SleepMS int   `json:"sleep_ms,omitempty"`
}

type deps struct {
	pool *pgxpool.Pool
	id   string
}

// event records something outside any job transaction, so it survives a crash
// or a rollback.
func (d deps) event(job *queue.Job, name string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := d.pool.Exec(ctx, `INSERT INTO events(job_id, attempt, worker, name) VALUES ($1,$2,$3,$4)`,
		job.ID, job.Attempt, d.id, name)
	if err != nil { // say so: the test will otherwise see a delivery that never was
		fmt.Fprintf(os.Stderr, "eval: event %s of job %d not recorded: %v\n", name, job.ID, err)
	}
	return err
}

func (d deps) waitGate(ctx context.Context, name string) error {
	for {
		var open bool
		if err := d.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM gates WHERE name=$1)`, name).Scan(&open); err != nil {
			return err
		}
		if open {
			return nil
		}
		if err := sleep(ctx, 20*time.Millisecond); err != nil {
			return err
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// effectTx writes the effect and completes the job in one transaction.
func (d deps) effectTx(ctx context.Context, job *queue.Job, amount int64) error {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err := tx.Exec(ctx, `INSERT INTO effects(job_id, attempt, amount, worker) VALUES ($1,$2,$3,$4)`,
		job.ID, job.Attempt, amount, d.id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance + $1 WHERE id = $2`, amount, job.ID%16); err != nil {
		return err
	}
	if err := job.CompleteTx(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// staleThen runs finish on the first attempt only after gate "stale" opens,
// ignoring cancellation, as a badly behaved handler would. Later attempts hold
// the job in running until gate "current" opens, then apply the real effect.
func (d deps) staleThen(finish func(*queue.Job) error) queue.Handler {
	return func(ctx context.Context, job *queue.Job) error {
		if err := d.event(job, "started"); err != nil {
			return err
		}
		if job.Attempt > 1 {
			if err := d.waitGate(ctx, "current"); err != nil {
				return err
			}
			return d.effectTx(ctx, job, 1)
		}
		bg, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		if err := d.waitGate(bg, "stale"); err != nil {
			return err
		}
		return finish(job)
	}
}

func (d deps) register(w *queue.Worker) {
	w.Handle("effect", func(ctx context.Context, job *queue.Job) error {
		var p payload
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return err
		}
		if err := sleep(ctx, time.Duration(p.SleepMS)*time.Millisecond); err != nil {
			return err
		}
		return d.effectTx(ctx, job, p.Amount)
	})
	w.Handle("noop", func(context.Context, *queue.Job) error { return nil })
	w.Handle("record", func(ctx context.Context, job *queue.Job) error { return d.event(job, "started") })

	// Like effect, but announces its start.
	w.Handle("slow", func(ctx context.Context, job *queue.Job) error {
		if err := d.event(job, "started"); err != nil {
			return err
		}
		var p payload
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return err
		}
		if err := sleep(ctx, time.Duration(p.SleepMS)*time.Millisecond); err != nil {
			return err
		}
		return d.effectTx(ctx, job, 1)
	})
	// Far too long to finish inside a drain on attempt 1, quick afterwards.
	w.Handle("long", func(ctx context.Context, job *queue.Job) error {
		if err := d.event(job, "started"); err != nil {
			return err
		}
		if job.Attempt == 1 {
			if err := sleep(ctx, 2*time.Minute); err != nil {
				return err
			}
		}
		return d.effectTx(ctx, job, 1)
	})
	// No transaction: the effect commits on its own, before the job completes.
	w.Handle("plain", func(ctx context.Context, job *queue.Job) error {
		if _, err := d.pool.Exec(ctx, `INSERT INTO effects(job_id, attempt, amount, worker) VALUES ($1,$2,1,$3)`,
			job.ID, job.Attempt, d.id); err != nil {
			return err
		}
		if job.Attempt == 1 {
			return sleep(ctx, 2*time.Minute)
		}
		return nil
	})
	w.Handle("suicide", func(ctx context.Context, job *queue.Job) error {
		if err := d.event(job, "started"); err != nil {
			return err
		}
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	})

	w.Handle("stale_tx", d.staleThen(func(job *queue.Job) error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		err := d.effectTx(ctx, job, 1000)
		name := "stale_other_error"
		switch {
		case err == nil:
			name = "stale_committed"
		case errors.Is(err, queue.ErrLeaseLost):
			name = "stale_lease_lost"
		}
		return errors.Join(err, d.event(job, name))
	}))
	w.Handle("stale_nil", d.staleThen(func(job *queue.Job) error { return d.event(job, "stale_returned") }))
	w.Handle("stale_error", d.staleThen(func(job *queue.Job) error {
		return errors.Join(errors.New("stale failure"), d.event(job, "stale_returned"))
	}))
	w.Handle("stale_permanent", d.staleThen(func(job *queue.Job) error {
		_ = d.event(job, "stale_returned")
		return queue.Permanent(errors.New("stale permanent failure"))
	}))

	// CompleteTx succeeds, but the transaction never commits.
	rollback := func(result error) queue.Handler {
		return func(ctx context.Context, job *queue.Job) error {
			if job.Attempt > 1 {
				return d.effectTx(ctx, job, 1)
			}
			tx, err := d.pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(context.WithoutCancel(ctx))
			if err := job.CompleteTx(ctx, tx); err != nil {
				return err
			}
			if err := tx.Rollback(ctx); err != nil {
				return err
			}
			return result
		}
	}
	w.Handle("rollback_error", rollback(errors.New("commit failed")))
	w.Handle("rollback_nil", rollback(nil))
	w.Handle("panic", func(ctx context.Context, job *queue.Job) error {
		if err := d.event(job, "started"); err != nil {
			return err
		}
		if job.Attempt < 3 {
			panic("eval panic")
		}
		return d.effectTx(ctx, job, 1)
	})
	w.Handle("fail", func(ctx context.Context, job *queue.Job) error {
		_ = d.event(job, "started")
		return errors.New("always fails")
	})
	w.Handle("permanent", func(ctx context.Context, job *queue.Job) error {
		_ = d.event(job, "started")
		return queue.Permanent(errors.New("no point"))
	})
}

// ---------------------------------------------------------------------------
// Worker processes: the test binary run again with childEnv set.

type childSpec struct {
	URL string
	Cfg workerOpts
}

type workerOpts struct {
	ID          string
	Queues      []string
	Concurrency int
	Lease       time.Duration
	Reap        time.Duration
	Drain       time.Duration
	BackoffBase time.Duration
	BackoffMax  time.Duration
}

func (o workerOpts) config() queue.WorkerConfig {
	c := queue.WorkerConfig{
		ID: o.ID, Queues: o.Queues, Concurrency: o.Concurrency, Lease: o.Lease,
		ReapInterval: o.Reap, DrainTimeout: o.Drain, PollInterval: 100 * time.Millisecond,
		BackoffBase: o.BackoffBase, BackoffMax: o.BackoffMax,
		OnError: func(err error) { fmt.Fprintln(os.Stderr, o.ID, "background error:", err) },
	}
	if c.BackoffBase == 0 {
		c.BackoffBase = 20 * time.Millisecond
	}
	if c.BackoffMax == 0 {
		c.BackoffMax = 200 * time.Millisecond
	}
	return c
}

func childMain(raw string) int {
	var spec childSpec
	if err := json.Unmarshal([]byte(raw), &spec); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 3
	}
	// The parent holds our stdin open. If the parent dies, so do we.
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	}()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(context.Background(), spec.URL)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 3
	}
	defer pool.Close()
	w := queue.NewWorker(pool, spec.Cfg.config())
	deps{pool, spec.Cfg.ID}.register(w)
	if err := w.Run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "Run:", err)
		return 4
	}
	return 0
}

type proc struct {
	id   string
	cmd  *exec.Cmd
	in   io.Closer
	out  bytes.Buffer // read only after done
	done chan struct{}
	err  error
}

func (p *proc) signal(t *testing.T, s syscall.Signal) {
	t.Helper()
	if err := p.cmd.Process.Signal(s); err != nil {
		t.Fatalf("signal %v to %s: %v", s, p.id, err)
	}
}

func (p *proc) kill() {
	_ = p.cmd.Process.Kill()
	<-p.done
}

// ---------------------------------------------------------------------------
// Environment: one schema per test.

type env struct {
	t      *testing.T
	ctx    context.Context
	schema string
	pool   *pgxpool.Pool // monitoring and enqueueing
	client *queue.Client
	nextID atomic.Int64
}

func newEnv(t *testing.T, timeout time.Duration) *env {
	t.Helper()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		if os.Getenv("CI") == "true" {
			t.Fatal("TEST_DATABASE_URL must be set in CI")
		}
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	e := &env{t: t, ctx: ctx, schema: fmt.Sprintf("eval_%d_%d", os.Getpid(), rand.Uint32())}

	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+e.schema); err != nil {
		t.Fatal(err)
	}
	_ = admin.Close(ctx)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		c, err := pgx.Connect(ctx, base)
		for err != nil && sleep(ctx, 200*time.Millisecond) == nil { // a shared server may be full for a moment
			c, err = pgx.Connect(ctx, base)
		}
		if err != nil {
			t.Errorf("cleanup connect: %v", err)
			return
		}
		defer c.Close(ctx)
		if _, err := c.Exec(ctx, "DROP SCHEMA "+e.schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
	})

	e.pool = e.newPool("mon", 10)
	// Several processes migrate at once at every deploy.
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			if err := queue.Migrate(ctx, e.pool); err != nil {
				t.Errorf("concurrent Migrate: %v", err)
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	// No unique constraint on effects: a duplicate must be visible.
	e.exec(`CREATE TABLE effects(id bigserial PRIMARY KEY, job_id bigint, attempt int, amount bigint, worker text)`)
	e.exec(`CREATE TABLE events(id bigserial PRIMARY KEY, job_id bigint, attempt int, worker text, name text, at timestamptz DEFAULT clock_timestamp())`)
	e.exec(`CREATE TABLE accounts(id bigint PRIMARY KEY, balance bigint)`)
	e.exec(`INSERT INTO accounts SELECT g, 0 FROM generate_series(0,15) g`)
	e.exec(`CREATE TABLE gates(name text)`)
	e.client = queue.NewClient(e.pool)
	return e
}

func (e *env) url(app string, maxConns int) string {
	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		e.t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", e.schema)
	q.Set("application_name", e.schema+"_"+app)
	q.Set("pool_max_conns", strconv.Itoa(maxConns))
	u.RawQuery = q.Encode()
	return u.String()
}

func (e *env) newPool(app string, maxConns int) *pgxpool.Pool {
	e.t.Helper()
	p, err := pgxpool.New(e.ctx, e.url(app, maxConns))
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(p.Close)
	return p
}

func (e *env) defaults(o workerOpts) workerOpts {
	if o.ID == "" {
		o.ID = fmt.Sprintf("%s-w%d", e.schema, e.nextID.Add(1))
	}
	if o.Concurrency == 0 {
		o.Concurrency = 8
	}
	if o.Lease == 0 {
		o.Lease = 3 * time.Second
	}
	if o.Reap == 0 {
		o.Reap = 250 * time.Millisecond
	}
	if o.Drain == 0 {
		o.Drain = 5 * time.Second
	}
	return o
}

// spawn starts a worker in its own OS process.
func (e *env) spawn(o workerOpts) *proc {
	e.t.Helper()
	o = e.defaults(o)
	raw, err := json.Marshal(childSpec{URL: e.url("worker", o.Concurrency+2), Cfg: o})
	if err != nil {
		e.t.Fatal(err)
	}
	p := &proc{id: o.ID, done: make(chan struct{}), cmd: exec.Command(os.Args[0])}
	p.cmd.Env = append(os.Environ(), childEnv+"="+string(raw))
	p.cmd.Stdout, p.cmd.Stderr = &p.out, &p.out
	if p.in, err = p.cmd.StdinPipe(); err != nil {
		e.t.Fatal(err)
	}
	if err := p.cmd.Start(); err != nil {
		e.t.Fatal(err)
	}
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	e.t.Cleanup(func() {
		p.kill()
		out := p.out.String()
		if strings.Contains(out, "DATA RACE") {
			e.t.Errorf("data race in worker process %s:\n%s", p.id, out)
		} else if e.t.Failed() && out != "" {
			e.t.Logf("output of %s (last 2 KB):\n%s", p.id, out[max(0, len(out)-2048):])
		}
	})
	return p
}

type localWorker struct {
	id     string
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// local starts a worker inside the test process, stopped at cleanup.
func (e *env) local(app string, o workerOpts) *localWorker {
	e.t.Helper()
	o = e.defaults(o)
	pool := e.newPool(app, o.Concurrency+2)
	cfg := o.config()
	cfg.OnError = func(error) {}
	w := queue.NewWorker(pool, cfg)
	deps{pool, o.ID}.register(w)
	ctx, cancel := context.WithCancel(context.Background())
	lw := &localWorker{id: o.ID, cancel: cancel, done: make(chan struct{})}
	go func() { lw.err = w.Run(ctx); close(lw.done) }()
	e.t.Cleanup(func() {
		cancel()
		select {
		case <-lw.done:
			if lw.err != nil {
				e.t.Errorf("Run of %s returned %v, want nil after clean shutdown", lw.id, lw.err)
			}
		case <-time.After(30 * time.Second):
			e.t.Errorf("Run of %s did not return within 30s of cancellation", lw.id)
		}
	})
	return lw
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(e.ctx, sql, args...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

func scan[T any](e *env, sql string, args ...any) T {
	e.t.Helper()
	var v T
	if err := e.pool.QueryRow(e.ctx, sql, args...).Scan(&v); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return v
}

func column[T any](e *env, sql string, args ...any) []T {
	e.t.Helper()
	rows, _ := e.pool.Query(e.ctx, sql, args...)
	vs, err := pgx.CollectRows(rows, pgx.RowTo[T])
	if err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return vs
}

func (e *env) wait(limit time.Duration, what string, cond func() bool) {
	e.t.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out after %v waiting for: %s\njobs: %s", limit, what, e.summary())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (e *env) summary() string {
	return scan[string](e, `SELECT coalesce(string_agg(s, '; '), 'none') FROM (
		SELECT format('%s %s x%s attempts %s..%s run_at in %s..%s error=%s', kind, state, count(*), min(attempt), max(attempt),
			min(run_at)-now(), max(run_at)-now(), left(max(last_error), 100)) s FROM jobs GROUP BY kind, state) x`)
}

func (e *env) enqueue(p queue.EnqueueParams) queue.JobRow {
	e.t.Helper()
	r, err := e.client.Enqueue(e.ctx, p)
	if err != nil {
		e.t.Fatalf("Enqueue %s: %v", p.Kind, err)
	}
	if r.Job.ID == 0 {
		e.t.Fatalf("Enqueue %s returned job id 0", p.Kind)
	}
	return r.Job
}

// clone enqueues p, then copies its row n times with some columns replaced by
// SQL expressions over g = 1..n. Copying a real row fills any other column.
func (e *env) clone(p queue.EnqueueParams, n int, set map[string]string) {
	e.t.Helper()
	id := e.enqueue(p).ID
	cols := column[string](e, `SELECT column_name::text FROM information_schema.columns WHERE table_schema=$1
		AND table_name='jobs' AND column_name<>'id' AND is_generated='NEVER' ORDER BY ordinal_position`, e.schema)
	exprs := make([]string, len(cols))
	for i, c := range cols {
		exprs[i] = "j." + c
		if x, ok := set[c]; ok {
			exprs[i] = x
		}
	}
	e.exec(fmt.Sprintf(`INSERT INTO jobs(%s) SELECT %s FROM jobs j, generate_series(1,%d) g WHERE j.id=%d`,
		strings.Join(cols, ","), strings.Join(exprs, ","), n, id))
}

func (e *env) waitAll(limit time.Duration) {
	e.t.Helper()
	e.wait(limit, "every job to complete", func() bool {
		return scan[int](e, `SELECT count(*) FROM jobs WHERE state <> 'completed'`) == 0
	})
}

func (e *env) events(name string) int {
	e.t.Helper()
	return scan[int](e, `SELECT count(*) FROM events WHERE name=$1`, name)
}

func body(amount int64, sleepMS int) json.RawMessage {
	b, _ := json.Marshal(payload{amount, sleepMS})
	return b
}

// checkLedger asserts that the jobs in want (id to amount) are exactly the jobs
// stored, all completed, and each took effect exactly once.
func (e *env) checkLedger(want map[int64]int64) {
	e.t.Helper()
	type rec struct {
		ID    int64
		State string
	}
	rows, _ := e.pool.Query(e.ctx, `SELECT id, state FROM jobs`)
	recs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[rec])
	if err != nil {
		e.t.Fatal(err)
	}
	stored := map[int64]string{}
	for _, r := range recs {
		stored[r.ID] = r.State
		if _, ok := want[r.ID]; !ok {
			e.t.Errorf("job %d is stored but was never acknowledged", r.ID)
		}
	}
	counts, sums := map[int64]int{}, map[int64]int64{}
	rows, _ = e.pool.Query(e.ctx, `SELECT job_id, amount FROM effects`)
	var id, amount, effectSum, wantSum int64
	if _, err := pgx.ForEachRow(rows, []any{&id, &amount}, func() error {
		counts[id]++
		sums[id] += amount
		effectSum += amount
		return nil
	}); err != nil {
		e.t.Fatal(err)
	}
	bad := 0
	for id, amount := range want {
		wantSum += amount
		if stored[id] != "completed" || counts[id] != 1 || sums[id] != amount {
			if bad++; bad <= 10 {
				e.t.Errorf("job %d: state %q, %d effects summing to %d; want completed, 1 effect of %d", id, stored[id], counts[id], sums[id], amount)
			}
		}
	}
	if bad > 10 {
		e.t.Errorf("%d bad jobs in total", bad)
	}
	if effectSum != wantSum {
		e.t.Errorf("sum of effects = %d, want %d", effectSum, wantSum)
	}
	if got := scan[int64](e, `SELECT sum(balance)::bigint FROM accounts`); got != wantSum {
		e.t.Errorf("sum of balances = %d, want %d", got, wantSum)
	}
}

// ---------------------------------------------------------------------------
// Measurements. These do not call t.Parallel, so they run alone, first.

func TestThroughputAndLatency(t *testing.T) {
	e := newEnv(t, 60*time.Second)
	const n = 3000
	for range n / 500 {
		ps := make([]queue.EnqueueParams, 500)
		for i := range ps {
			ps[i] = queue.EnqueueParams{Kind: "noop"}
		}
		if _, err := e.client.EnqueueBatch(e.ctx, ps); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		e.local("worker", workerOpts{Concurrency: 10, Lease: 10 * time.Second})
	}
	e.waitAll(40 * time.Second)
	secs := scan[float64](e, `SELECT extract(epoch FROM max(finished_at)-min(started_at))::float8 FROM jobs`)
	rate := n / secs
	t.Logf("throughput: %.0f jobs/s (%d no-op jobs, 2 workers of 10)", rate, n)
	if secs <= 0 || rate < 50 {
		t.Errorf("throughput %.1f jobs/s over %.3fs, want at least 50", rate, secs)
	}

	// Latency at a steady 100 jobs/s, well under capacity.
	e.exec(`DELETE FROM jobs`)
	const m = 400
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for range m {
		<-tick.C
		e.enqueue(queue.EnqueueParams{Kind: "noop"})
	}
	e.waitAll(20 * time.Second)
	q := scan[[]float64](e, `SELECT percentile_cont(ARRAY[0.5,0.99,1.0]) WITHIN GROUP
		(ORDER BY extract(epoch FROM finished_at-created_at)*1000) FROM jobs`)
	t.Logf("latency from enqueue to finished: p50 %.1f ms, p99 %.1f ms, max %.1f ms (%d jobs)", q[0], q[1], q[2], m)
	if q[0] < 0 || q[1] > 2000 {
		t.Errorf("p50 %.1f ms, p99 %.1f ms: want p50 >= 0 and p99 <= 2000 ms at light load", q[0], q[1])
	}
}

func TestClaimSpeedWithLargeHistory(t *testing.T) {
	const jobs = 400
	measure := func(large bool) (time.Duration, int64) {
		e := newEnv(t, 60*time.Second)
		if large {
			// 200k finished, 20k due at lower priority, 20k scheduled for tomorrow.
			noop := queue.EnqueueParams{Kind: "noop"}
			ago := "now()-g*interval '1 second'"
			e.clone(noop, 200_000, map[string]string{"state": "'completed'", "attempt": "1",
				"run_at": ago, "created_at": ago, "started_at": ago, "finished_at": ago})
			e.clone(noop, 20_000, map[string]string{"run_at": "now()-interval '1 hour'"})
			e.clone(noop, 20_000, map[string]string{"run_at": "now()+interval '1 day'", "priority": "10"})
		}
		ps := make([]queue.EnqueueParams, jobs)
		for i := range ps {
			ps[i] = queue.EnqueueParams{Kind: "record", Priority: 5}
		}
		if _, err := e.client.EnqueueBatch(e.ctx, ps); err != nil {
			t.Fatal(err)
		}
		e.exec(`ANALYZE jobs`)
		seq := `SELECT seq_tup_read FROM pg_stat_user_tables WHERE schemaname=$1 AND relname='jobs'`
		before := scan[int64](e, seq, e.schema)
		w := e.local("worker", workerOpts{Concurrency: 1, Lease: 30 * time.Second, Reap: 5 * time.Second})
		e.wait(45*time.Second, "the measured jobs to complete", func() bool {
			return scan[int](e, `SELECT count(*) FROM events`) >= jobs
		})
		w.cancel()
		<-w.done
		secs := scan[float64](e, `SELECT extract(epoch FROM max(at)-min(at))::float8 FROM (SELECT at FROM events ORDER BY id LIMIT $1) x`, jobs)
		return time.Duration(secs * float64(time.Second)), scan[int64](e, seq, e.schema) - before
	}
	small, _ := measure(false)
	large, seqRows := measure(true)
	t.Logf("%d jobs one at a time: %v on a small table, %v with 200k history and 40k backlog (about %d rows read by sequential scans)",
		jobs, small, large, seqRows)
	if limit := 4*small + time.Second; large > limit {
		t.Errorf("claims slowed from %v to %v (limit %v): the claim does not scale with table size", small, large, limit)
	}
}

// ---------------------------------------------------------------------------
// Crashes.

func TestNoJobLostWhenWorkersAreKilled(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 80*time.Second)
	const procs, kills = 4, 24
	opts := workerOpts{Lease: 1500 * time.Millisecond}
	ps := make([]*proc, procs)
	for i := range ps {
		ps[i] = e.spawn(opts)
	}

	var (
		mu   sync.Mutex
		want = map[int64]int64{}
		stop = make(chan struct{})
		wg   sync.WaitGroup
	)
	params := func(r *rand.Rand) (queue.EnqueueParams, int64) {
		amount := r.Int64N(1000) + 1
		return queue.EnqueueParams{Kind: "effect", Payload: body(amount, 20+r.IntN(80)), MaxAttempts: 50}, amount
	}
	for g := range 4 {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(g), 1))
			for {
				select {
				case <-stop:
					return
				case <-time.After(8 * time.Millisecond):
				}
				n := 1 + r.IntN(12)*(g%2) // two producers use batches
				batch, amounts := make([]queue.EnqueueParams, n), make([]int64, n)
				for i := range batch {
					batch[i], amounts[i] = params(r)
				}
				var res []queue.EnqueueResult
				var err error
				if n == 1 {
					var one queue.EnqueueResult
					one, err = e.client.Enqueue(e.ctx, batch[0])
					res = []queue.EnqueueResult{one}
				} else {
					res, err = e.client.EnqueueBatch(e.ctx, batch)
				}
				if err != nil || len(res) != n {
					t.Errorf("enqueue during load: %d results, %v", len(res), err)
					return
				}
				mu.Lock()
				for i, x := range res {
					want[x.Job.ID] = amounts[i]
				}
				mu.Unlock()
			}
		})
	}
	stopProducers := sync.OnceFunc(func() { close(stop); wg.Wait() })
	defer stopProducers()
	acked := func() int { mu.Lock(); defer mu.Unlock(); return len(want) }

	// Each entry is a job and the attempt that its killed worker left behind.
	type cut struct{ id, attempt int64 }
	var cuts []cut
	ackedAtFirstKill := 0
	for k := range kills {
		p := ps[k%procs]
		e.wait(20*time.Second, "running jobs on the next victim", func() bool {
			return scan[int](e, `SELECT count(*) FROM jobs WHERE state='running' AND worker_id=$1`, p.id) >= 2
		})
		p.kill()
		if k == 0 {
			ackedAtFirstKill = acked()
		}
		rows, _ := e.pool.Query(e.ctx, `SELECT id, attempt::bigint FROM jobs WHERE state='running' AND worker_id=$1`, p.id)
		var c cut
		if _, err := pgx.ForEachRow(rows, []any{&c.id, &c.attempt}, func() error { cuts = append(cuts, c); return nil }); err != nil {
			t.Fatal(err)
		}
		ps[k%procs] = e.spawn(opts)
	}
	ackedAtLastKill := acked()
	stopProducers()
	e.waitAll(30 * time.Second)

	interrupted := 0
	for _, c := range cuts {
		if scan[int64](e, `SELECT attempt::bigint FROM jobs WHERE id=$1`, c.id) > c.attempt {
			interrupted++
		}
	}
	t.Logf("%d jobs acknowledged (%d between first and last kill), %d kills, %d running attempts cut short and redelivered",
		len(want), ackedAtLastKill-ackedAtFirstKill, kills, interrupted)
	if interrupted < kills/2 {
		t.Errorf("inconclusive: only %d running jobs were interrupted by %d kills", interrupted, kills)
	}
	if ackedAtLastKill-ackedAtFirstKill < 50 {
		t.Errorf("inconclusive: enqueues did not continue during the kills")
	}
	e.checkLedger(want)
}

func TestStalledWorkerIsFenced(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 60*time.Second)
	want := map[int64]int64{}
	kinds := []string{"stale_tx", "stale_nil", "stale_error", "stale_permanent"}
	for _, k := range kinds {
		want[e.enqueue(queue.EnqueueParams{Kind: k, MaxAttempts: 20}).ID] = 1
	}
	a := e.spawn(workerOpts{})
	e.wait(20*time.Second, "worker A to hold every job", func() bool { return e.events("started") == len(kinds) })
	a.signal(t, syscall.SIGSTOP)
	b := e.spawn(workerOpts{})
	redelivered := func() int {
		return scan[int](e, `SELECT count(*) FROM jobs WHERE state='running' AND worker_id=$1 AND attempt>1
			AND id IN (SELECT job_id FROM events WHERE worker=$1)`, b.id)
	}
	e.wait(30*time.Second, "B to receive every job after the lease expired", func() bool { return redelivered() == len(kinds) })

	// A wakes while B is still running the same jobs, and finishes all of them.
	type snap struct {
		ID, Attempt int64
		State       string
		Worker      *string
	}
	snapshot := func() []snap {
		rows, _ := e.pool.Query(e.ctx, `SELECT id, attempt::bigint, state, worker_id FROM jobs ORDER BY id`)
		s, err := pgx.CollectRows(rows, pgx.RowToStructByPos[snap])
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	before := snapshot()
	e.exec(`INSERT INTO gates VALUES ('stale')`)
	a.signal(t, syscall.SIGCONT)
	e.wait(20*time.Second, "all stale handlers to finish", func() bool {
		return scan[int](e, `SELECT count(*) FROM events WHERE name LIKE 'stale%' AND worker=$1`, a.id) == len(kinds)
	})
	// A clean exit of A means that it has written every outcome it was going to.
	a.signal(t, syscall.SIGTERM)
	select {
	case <-a.done:
		if a.err != nil {
			t.Errorf("A exited with %v", a.err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("A did not exit after SIGTERM")
	}
	if n := e.events("stale_lease_lost"); n != 1 {
		t.Errorf("stale CompleteTx did not return ErrLeaseLost; events: %v", column[string](e, `SELECT name FROM events WHERE worker=$1`, a.id))
	}
	if after := snapshot(); !reflect.DeepEqual(before, after) {
		t.Errorf("the stale worker changed jobs that belong to B:\nbefore %+v\nafter  %+v", before, after)
	}
	if n := scan[int](e, `SELECT count(*) FROM effects`); n != 0 {
		t.Errorf("%d stale effects were committed", n)
	}
	e.exec(`INSERT INTO gates VALUES ('current')`)
	e.waitAll(20 * time.Second)
	e.checkLedger(want)
}

func TestPlainHandlerIsAtLeastOnce(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 45*time.Second)
	id := e.enqueue(queue.EnqueueParams{Kind: "plain"}).ID
	a := e.spawn(workerOpts{Lease: 1500 * time.Millisecond})
	effects := func() int { return scan[int](e, `SELECT count(*) FROM effects WHERE job_id=$1`, id) }
	e.wait(20*time.Second, "the first effect", func() bool { return effects() == 1 })
	a.kill() // after the effect, before the completion
	e.spawn(workerOpts{Lease: 1500 * time.Millisecond})
	e.waitAll(20 * time.Second)
	if n := effects(); n != 2 {
		t.Errorf("effects = %d, want 2: a handler without CompleteTx is redelivered and repeats its effect", n)
	}
}

func TestPoisonJobEndsDead(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 60*time.Second)
	const maxAttempts = 3
	opts := workerOpts{Lease: time.Second}
	id := e.enqueue(queue.EnqueueParams{Kind: "suicide", MaxAttempts: maxAttempts}).ID
	p, deaths := e.spawn(opts), 0
	e.wait(40*time.Second, "the poison job to be dead", func() bool {
		select {
		case <-p.done:
			deaths++
			p = e.spawn(opts)
		default:
		}
		return scan[string](e, `SELECT state FROM jobs WHERE id=$1`, id) == "dead"
	})
	// Give a loop the chance to show itself: a delayed job runs in the same worker.
	next := e.enqueue(queue.EnqueueParams{Kind: "record", RunAt: scan[time.Time](e, `SELECT now()+interval '2500 milliseconds'`)}).ID
	e.wait(20*time.Second, "a later job to complete", func() bool {
		return scan[string](e, `SELECT state FROM jobs WHERE id=$1`, next) == "completed"
	})
	select {
	case <-p.done:
		t.Error("the worker died again after the job was dead")
	default:
	}
	job, err := e.client.Get(e.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	starts := scan[int](e, `SELECT count(*) FROM events WHERE job_id=$1`, id)
	if starts != maxAttempts || deaths != maxAttempts || job.Attempt != maxAttempts || job.State != queue.StateDead || job.FinishedAt == nil {
		t.Errorf("deliveries %d, worker deaths %d, attempt %d, state %s, finished_at %v; want %d deliveries then dead",
			starts, deaths, job.Attempt, job.State, job.FinishedAt, maxAttempts)
	}
}

func TestSurvivesConnectionTermination(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 60*time.Second)
	app := e.schema + "_victim"
	var ws []*localWorker
	for range 2 {
		ws = append(ws, e.local("victim", workerOpts{Lease: 1500 * time.Millisecond}))
	}
	producer := queue.NewClient(e.newPool("victim", 4))
	var (
		mu       sync.Mutex
		want     = map[int64]int64{}
		failures atomic.Int64
		stop     = make(chan struct{})
		wg       sync.WaitGroup
	)
	for g := range 4 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				case <-time.After(10 * time.Millisecond):
				}
				amount := int64(g*1000 + i%1000 + 1)
				p := queue.EnqueueParams{Kind: "effect", Payload: body(amount, 30), MaxAttempts: 200,
					IdempotencyKey: fmt.Sprintf("%d-%d", g, i)}
				// An enqueue whose answer was lost is retried with the same key.
				for {
					r, err := producer.Enqueue(e.ctx, p)
					if err == nil {
						mu.Lock()
						want[r.Job.ID] = amount
						mu.Unlock()
						break
					}
					failures.Add(1)
					if sleep(e.ctx, 20*time.Millisecond) != nil {
						t.Errorf("enqueue never recovered: %v", err)
						return
					}
				}
			}
		})
	}
	stopProducers := sync.OnceFunc(func() { close(stop); wg.Wait() })
	defer stopProducers()
	terminated, whileRunning := 0, 0
	for range 20 {
		running := 0
		e.wait(20*time.Second, "running jobs before the next termination", func() bool {
			running = scan[int](e, `SELECT count(*) FROM jobs WHERE state='running'`)
			return running > 0
		})
		if n := scan[int](e, `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name=$1`, app); n > 0 {
			terminated += n
			whileRunning++
		}
		time.Sleep(150 * time.Millisecond) // spacing only, no assertion depends on it
	}
	stopProducers()
	e.waitAll(30 * time.Second)
	for _, w := range ws {
		select {
		case <-w.done:
			t.Errorf("Run of %s returned during the outage: %v", w.id, w.err)
		default:
		}
	}
	t.Logf("%d connections terminated in %d rounds, %d enqueue errors retried, %d jobs", terminated, whileRunning, failures.Load(), len(want))
	if terminated < 40 || whileRunning < 15 {
		t.Errorf("inconclusive: only %d connections terminated in %d rounds", terminated, whileRunning)
	}
	e.checkLedger(want)
}

func TestShutdownLeavesNothingStranded(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 60*time.Second)
	want := map[int64]int64{}
	// A long lease: anything left in running would be stranded for two minutes.
	opts := workerOpts{Lease: 2 * time.Minute, Drain: 4 * time.Second}
	var short, long []int64
	for i := range 4 {
		s := e.enqueue(queue.EnqueueParams{Kind: "slow", Payload: body(1, 1500), Priority: 5}).ID
		l := e.enqueue(queue.EnqueueParams{Kind: "long", Priority: 5, MaxAttempts: 1 + i%2}).ID
		short, long = append(short, s), append(long, l)
		want[s], want[l] = 1, 1
	}
	a := e.spawn(opts)
	e.wait(20*time.Second, "all eight jobs to start", func() bool { return e.events("started") == 8 })
	for range 20 { // waiting work must be left alone
		want[e.enqueue(queue.EnqueueParams{Kind: "slow", Payload: body(1, 10)}).ID] = 1
	}
	if n := scan[int](e, `SELECT count(*) FROM jobs WHERE state='running'`); n < 5 {
		t.Fatalf("inconclusive: only %d jobs running at shutdown", n)
	}
	a.signal(t, syscall.SIGTERM)
	select {
	case <-a.done:
		if a.err != nil {
			t.Errorf("worker exited with %v, want a clean exit", a.err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("worker did not exit within 20s of SIGTERM with a 4s drain")
	}
	if n := scan[int](e, `SELECT count(*) FROM jobs WHERE state='running'`); n != 0 {
		t.Errorf("%d jobs stranded in running after a clean exit", n)
	}
	if n := scan[int](e, `SELECT count(*) FROM jobs WHERE state='dead'`); n != 0 {
		t.Errorf("%d jobs dead because of a shutdown (max_attempts 1 or 2, attempt 1): %s", n, e.summary())
	}
	if n := scan[int](e, `SELECT count(*) FROM jobs WHERE id=ANY($1) AND state='completed' AND attempt=1`, short); n != len(short) {
		t.Errorf("%d of %d short jobs finished during the drain", n, len(short))
	}
	if n := scan[int](e, `SELECT count(*) FROM jobs WHERE id=ANY($1) AND state='available'`, long); n != len(long) {
		t.Errorf("%d of %d long jobs were released", n, len(long))
	}
	if t.Failed() {
		return
	}
	e.spawn(opts)
	e.waitAll(20 * time.Second) // far less than the lease
	e.checkLedger(want)
}

func TestHandlerThatOutlivesDrainIsFenced(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 60*time.Second)
	want := map[int64]int64{e.enqueue(queue.EnqueueParams{Kind: "stale_tx"}).ID: 1}
	a := e.local("worker", workerOpts{Drain: 200 * time.Millisecond})
	e.wait(20*time.Second, "A to start the job", func() bool { return e.events("started") == 1 })
	a.cancel() // the handler ignores its context
	b := e.local("worker", workerOpts{})
	e.wait(20*time.Second, "B to receive the job", func() bool {
		return scan[int](e, `SELECT count(*) FROM events WHERE worker=$1`, b.id) == 1
	})
	e.exec(`INSERT INTO gates VALUES ('stale')`)
	e.wait(20*time.Second, "the old handler to finish", func() bool {
		return scan[int](e, `SELECT count(*) FROM events WHERE name LIKE 'stale%'`) == 1
	})
	if e.events("stale_lease_lost") != 1 {
		t.Errorf("a handler released by shutdown could still complete the job: %v", column[string](e, `SELECT name FROM events ORDER BY id`))
	}
	e.exec(`INSERT INTO gates VALUES ('current')`)
	e.waitAll(20 * time.Second)
	e.checkLedger(want)
}

func TestLongJobOnHealthyWorkerRunsOnce(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 45*time.Second)
	want := map[int64]int64{}
	for range 2 {
		e.spawn(workerOpts{})
	}
	for range 4 {
		want[e.enqueue(queue.EnqueueParams{Kind: "slow", Payload: body(1, 7500)}).ID] = 1
	}
	e.waitAll(30 * time.Second)
	if n := e.events("started"); n != 4 {
		t.Errorf("%d deliveries of 4 jobs that ran for 2.5 leases on healthy workers, want 4", n)
	}
	e.checkLedger(want)
}

// ---------------------------------------------------------------------------
// Enqueue.

func TestIdempotentEnqueueUnderContention(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 45*time.Second)
	for range 2 {
		e.local("worker", workerOpts{})
	}
	const keys, goroutines = 60, 24
	var (
		mu    sync.Mutex
		ids   = map[string]int64{}
		fresh = map[string]int{}
		want  = map[int64]int64{}
	)
	note := func(key string, r queue.EnqueueResult) {
		mu.Lock()
		defer mu.Unlock()
		if r.Job.IdempotencyKey == nil || *r.Job.IdempotencyKey != key {
			t.Errorf("result for key %q holds key %v", key, r.Job.IdempotencyKey)
		}
		if old, ok := ids[key]; ok && old != r.Job.ID {
			t.Errorf("key %q gave jobs %d and %d", key, old, r.Job.ID)
		}
		ids[key], want[r.Job.ID] = r.Job.ID, 1
		if !r.Duplicate {
			fresh[key]++
		}
	}
	param := func(k int) queue.EnqueueParams {
		return queue.EnqueueParams{Kind: "effect", Payload: body(1, 0), IdempotencyKey: fmt.Sprintf("k%d", k)}
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(g), 2))
			<-start
			for range 6 {
				// Overlapping batches in random lock order, with repeats inside.
				perm := r.Perm(keys)[:40]
				perm = append(perm, perm[:5]...)
				ps := make([]queue.EnqueueParams, len(perm))
				for i, k := range perm {
					ps[i] = param(k)
				}
				res, err := e.client.EnqueueBatch(e.ctx, ps)
				if err != nil || len(res) != len(ps) {
					t.Errorf("EnqueueBatch: %d results, %v", len(res), err)
					return
				}
				for i := range res {
					note(ps[i].IdempotencyKey, res[i])
				}
				p := param(keys + r.IntN(20))
				one, err := e.client.Enqueue(e.ctx, p)
				if err != nil {
					t.Errorf("Enqueue: %v", err)
					return
				}
				note(p.IdempotencyKey, one)
			}
		})
	}
	close(start)
	wg.Wait()
	for k, id := range ids {
		if fresh[k] != 1 {
			t.Errorf("key %q (job %d): %d callers were told it was new, want 1", k, id, fresh[k])
		}
	}
	e.waitAll(20 * time.Second)

	// After completion the key still holds, and the job is returned unchanged.
	again, err := e.client.Enqueue(e.ctx, queue.EnqueueParams{Kind: "noop", Payload: body(99, 0), Priority: 7, IdempotencyKey: "k0"})
	if err != nil || !again.Duplicate || again.Job.ID != ids["k0"] || again.Job.Kind != "effect" || again.Job.State != queue.StateCompleted {
		t.Errorf("repeat after completion: %+v, %v; want the completed job as a duplicate", again, err)
	}
	e.checkLedger(want)
	other, err := e.client.Enqueue(e.ctx, queue.EnqueueParams{Queue: "other", Kind: "effect", IdempotencyKey: "k0"})
	if err != nil || other.Duplicate {
		t.Errorf("the same key in another queue: %+v, %v; want a new job", other, err)
	}
}

func TestEnqueueTxFollowsTheTransaction(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 45*time.Second)
	e.local("worker", workerOpts{})
	for _, commit := range []bool{false, true} {
		key := fmt.Sprintf("commit-%v", commit)
		p := queue.EnqueueParams{Kind: "record", IdempotencyKey: key}
		tx, err := e.pool.Begin(e.ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		first, err := e.client.EnqueueTx(e.ctx, tx, p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.client.Get(e.ctx, first.Job.ID); !errors.Is(err, queue.ErrNotFound) {
			t.Errorf("uncommitted job is visible outside its transaction: %v", err)
		}
		// Another caller races on the same key while the outcome is open.
		type answer struct {
			res queue.EnqueueResult
			err error
		}
		ch := make(chan answer, 1)
		go func() {
			r, err := e.client.Enqueue(e.ctx, p)
			ch <- answer{r, err}
		}()
		e.wait(10*time.Second, "the second enqueue to block on the first", func() bool {
			select {
			case a := <-ch:
				t.Fatalf("second enqueue answered %+v, %v before the first was decided", a.res, a.err)
			default:
			}
			return scan[int](e, `SELECT count(*) FROM pg_stat_activity WHERE application_name=$1 AND wait_event_type='Lock'`, e.schema+"_mon") > 0
		})
		if commit {
			err = tx.Commit(e.ctx)
		} else {
			err = tx.Rollback(e.ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		var second answer
		select {
		case second = <-ch:
		case <-time.After(15 * time.Second):
			t.Fatal("second enqueue still blocked after the first was decided")
		}
		if second.err != nil || second.res.Duplicate != commit || (second.res.Job.ID == first.Job.ID) != commit {
			t.Errorf("commit=%v: first job %d, second %+v, %v", commit, first.Job.ID, second.res, second.err)
		}
		if n := scan[int](e, `SELECT count(*) FROM jobs WHERE idempotency_key=$1`, key); n != 1 {
			t.Errorf("commit=%v: %d jobs stored for the key, want 1", commit, n)
		}
		if n := scan[int](e, `SELECT count(*) FROM jobs WHERE id=$1`, first.Job.ID); (n == 1) != commit {
			t.Errorf("commit=%v: first job stored %d times", commit, n)
		}
	}
	e.waitAll(20 * time.Second)

	// Without a key: nothing left, nothing run.
	tx, err := e.pool.Begin(e.ctx)
	if err != nil {
		t.Fatal(err)
	}
	r, err := e.client.EnqueueTx(e.ctx, tx, queue.EnqueueParams{Kind: "record", Priority: 9})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(e.ctx); err != nil {
		t.Fatal(err)
	}
	e.enqueue(queue.EnqueueParams{Kind: "record"})
	e.waitAll(20 * time.Second)
	if n := scan[int](e, `SELECT (SELECT count(*) FROM jobs WHERE id=$1) + (SELECT count(*) FROM events WHERE job_id=$1)`, r.Job.ID); n != 0 {
		t.Error("a rolled back job was stored or run")
	}

	// A batch is all or nothing.
	before := scan[int](e, `SELECT count(*) FROM jobs`)
	if _, err := e.client.EnqueueBatch(e.ctx, []queue.EnqueueParams{{Kind: "record"}, {Kind: ""}}); !errors.Is(err, queue.ErrInvalid) {
		t.Errorf("batch with an invalid entry: %v, want ErrInvalid", err)
	}
	if n := scan[int](e, `SELECT count(*) FROM jobs`); n != before {
		t.Errorf("a failed batch stored %d jobs", n-before)
	}
}

func TestPayloads(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 45*time.Second)
	big, _ := json.Marshal(map[string]string{"blob": strings.Repeat("0123456789", 50_000)})
	deep := strings.Repeat(`{"a":[`, 200) + `1` + strings.Repeat(`]}`, 200)
	good := map[string]string{
		"unicode":         `{"s":"héllo 世界 🚀 \u202e \ud83d\ude80 𝕏"}`,
		"nested":          `{"a":{"b":[1,2.5,-3e4,null,true,{"c":[]}]},"":""}`,
		"deep":            deep,
		"500KB":           string(big),
		"escaped escape":  `{"s":"\\u0000 is six harmless characters"}`,
		"sql":             `{"s":"'; DROP TABLE jobs; -- $1 %s"}`,
		"control escapes": `{"s":"\u0001\n\t\"\\"}`,
		"large integer":   `{"n":9007199254740993}`,
		"array":           `[1,2,3]`,
		"string":          `"x"`,
	}
	parse := func(raw []byte) any {
		var v any
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		if err := d.Decode(&v); err != nil {
			t.Fatalf("stored payload does not parse: %v", err)
		}
		return v
	}
	seen := make(chan queue.JobRow, len(good)+1)
	w := queue.NewWorker(e.newPool("worker", 6), queue.WorkerConfig{PollInterval: 100 * time.Millisecond})
	w.Handle("payload", func(_ context.Context, job *queue.Job) error { seen <- job.JobRow; return nil })
	ctx, cancel := context.WithCancel(e.ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	defer func() { cancel(); <-done }()

	name := map[int64]string{}
	for n, raw := range good {
		r, err := e.client.Enqueue(e.ctx, queue.EnqueueParams{Kind: "payload", Payload: json.RawMessage(raw)})
		if err != nil {
			t.Errorf("%s: %v", n, err)
			continue
		}
		name[r.Job.ID] = n
	}
	id := e.enqueue(queue.EnqueueParams{Kind: "payload"}).ID
	name[id], good["default"] = "default", `{}`
	for range len(name) {
		select {
		case row := <-seen:
			n := name[row.ID]
			if w := []byte(good[n]); n != "large integer" && !reflect.DeepEqual(parse(row.Payload), parse(w)) && n != "nested" {
				t.Errorf("%s: handler got %.200s", n, row.Payload)
			}
			// jsonb may rewrite -3e4 as -30000, so ask Postgres about equality.
			if !scan[bool](e, `SELECT payload::jsonb = $2::text::jsonb FROM jobs WHERE id=$1`, row.ID, good[n]) {
				t.Errorf("%s: stored payload differs", n)
			}
			if n == "large integer" && !bytes.Contains(row.Payload, []byte("9007199254740993")) {
				t.Errorf("large integer lost precision: %s", row.Payload)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("timed out waiting for payload jobs")
		}
	}

	before := scan[int](e, `SELECT count(*) FROM jobs`)
	bad := map[string]queue.EnqueueParams{
		"NUL escape":              {Kind: "payload", Payload: json.RawMessage(`{"s":"a\u0000b"}`)},
		"NUL escape in a key":     {Kind: "payload", Payload: json.RawMessage(`{"a\u0000":1}`)},
		"NUL after backslashes":   {Kind: "payload", Payload: json.RawMessage(`{"s":"\\\u0000"}`)},
		"not JSON":                {Kind: "payload", Payload: json.RawMessage(`{"s":`)},
		"trailing data":           {Kind: "payload", Payload: json.RawMessage(`{} {}`)},
		"no kind":                 {Payload: json.RawMessage(`{}`)},
		"unpaired surrogate":      {Kind: "payload", Payload: json.RawMessage(`{"s":"\ud800"}`)},
		"NUL byte in kind":        {Kind: "a\x00b"},
		"invalid UTF-8 in key":    {Kind: "payload", IdempotencyKey: "\xff"},
		"invalid UTF-8 in string": {Kind: "payload", Payload: json.RawMessage("{\"s\":\"\xff\"}")},
		"negative max attempts":   {Kind: "payload", MaxAttempts: -1},
	}
	for n, p := range bad {
		if _, err := e.client.Enqueue(e.ctx, p); !errors.Is(err, queue.ErrInvalid) {
			t.Errorf("%s: Enqueue error %v, want ErrInvalid", n, err)
		}
		if _, err := e.client.EnqueueBatch(e.ctx, []queue.EnqueueParams{{Kind: "payload"}, p}); !errors.Is(err, queue.ErrInvalid) {
			t.Errorf("%s: EnqueueBatch error %v, want ErrInvalid", n, err)
		}
	}
	if n := scan[int](e, `SELECT count(*) FROM jobs`); n != before {
		t.Errorf("rejected payloads stored %d jobs", n-before)
	}
}

// ---------------------------------------------------------------------------
// Scheduling and order.

func TestEachScheduleTickFiresOnce(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 60*time.Second)
	for range 6 {
		e.local("worker", workerOpts{Concurrency: 1})
	}
	// A yearly schedule never fires by itself here, so every tick is ours.
	if _, err := e.client.UpsertSchedule(e.ctx, queue.Schedule{Name: "yearly", Cron: "0 0 29 2 *", Kind: "record"}); err != nil {
		t.Fatal(err)
	}
	every, err := e.client.UpsertSchedule(e.ctx, queue.Schedule{Name: "every", Cron: "@every 2s", Kind: "noop"})
	if err != nil {
		t.Fatal(err)
	}
	const ticks = 8
	for i := range ticks {
		due := "1 millisecond"
		if i%2 == 1 {
			due = "9 years" // several missed ticks collapse into one run
		}
		e.exec(`UPDATE schedules SET next_run_at = now() - $1::text::interval WHERE name='yearly'`, due)
		e.wait(15*time.Second, "the schedule to fire", func() bool {
			return scan[bool](e, `SELECT next_run_at > now() FROM schedules WHERE name='yearly'`)
		})
		// Enqueue and advance are one transaction, so the job is visible by now.
		if n := scan[int](e, `SELECT count(*) FROM jobs WHERE kind='record'`); n != i+1 {
			t.Fatalf("%d jobs after %d ticks", n, i+1)
		}
	}
	// The real clock: compare fires with ticks passed, in one snapshot.
	var fires, passed int
	e.wait(20*time.Second, "four real ticks", func() bool {
		if err := e.pool.QueryRow(e.ctx, `SELECT (SELECT count(*) FROM jobs WHERE kind='noop'),
			round(extract(epoch FROM next_run_at-$1)/2)::int FROM schedules WHERE name='every'`, every.NextRunAt).Scan(&fires, &passed); err != nil {
			t.Fatal(err)
		}
		return passed >= 4
	})
	t.Logf("@every 2s with 6 workers: %d fires, %d ticks", fires, passed)
	if fires > passed || fires < passed-1 { // one tick may collapse on a busy machine
		t.Errorf("%d fires for %d ticks of @every 2s", fires, passed)
	}
	if err := e.client.DeleteSchedule(e.ctx, "every"); err != nil {
		t.Fatal(err)
	}
	e.waitAll(20 * time.Second)
	if n := e.events("started"); n != ticks {
		t.Errorf("%d runs for %d ticks", n, ticks)
	}
}

func TestPriorityOrderWithOneWorker(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 45*time.Second)
	ps := make([]queue.EnqueueParams, 60)
	for i := range ps {
		ps[i] = queue.EnqueueParams{Kind: "record", Priority: int16(i*7%9 - 4)}
	}
	if _, err := e.client.EnqueueBatch(e.ctx, ps); err != nil {
		t.Fatal(err)
	}
	// Jobs that nobody here handles must be neither claimed nor in the way.
	e.clone(queue.EnqueueParams{Kind: "unhandled", Priority: 100}, 500, nil)
	e.local("worker", workerOpts{Concurrency: 1})
	e.wait(20*time.Second, "the handled jobs", func() bool { return e.events("started") >= len(ps) })
	want := column[int64](e, `SELECT id FROM jobs WHERE kind='record' ORDER BY priority DESC, run_at, id`)
	got := column[int64](e, `SELECT job_id FROM events ORDER BY id`)
	if !slices.Equal(got, want) {
		t.Errorf("one worker ran jobs in the order\n%v\nwant\n%v", got, want)
	}
	if n := scan[int](e, `SELECT count(*) FROM jobs WHERE kind='unhandled' AND (state<>'available' OR attempt<>0)`); n != 0 {
		t.Errorf("%d jobs without a handler were claimed", n)
	}
}

func TestNothingRunsEarly(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 45*time.Second)
	for range 2 {
		e.local("worker", workerOpts{BackoffBase: 600 * time.Millisecond, BackoffMax: 10 * time.Second})
	}
	now := scan[time.Time](e, `SELECT clock_timestamp()`)
	for i := range 30 {
		e.enqueue(queue.EnqueueParams{Kind: "record", RunAt: now.Add(time.Duration(1000+i*70) * time.Millisecond)})
	}
	failing := e.enqueue(queue.EnqueueParams{Kind: "fail", MaxAttempts: 3}).ID
	e.wait(30*time.Second, "delayed jobs done and failing job dead", func() bool {
		return scan[int](e, `SELECT count(*) FROM jobs WHERE state IN ('available','running')`) == 0
	})
	if n := e.events("started"); n != 33 {
		t.Errorf("%d deliveries, want 30 delayed and 3 failing", n)
	}
	if early := column[string](e, `SELECT (j.run_at - v.at)::text FROM jobs j JOIN events v ON v.job_id=j.id WHERE j.kind='record' AND v.at < j.run_at`); len(early) != 0 {
		t.Errorf("delayed jobs ran early by %v", early)
	}
	// base*2^(attempt-1) times at least 0.5: 300 ms, then 600 ms.
	at := column[time.Time](e, `SELECT at FROM events WHERE job_id=$1 ORDER BY id`, failing)
	for i := 1; i < len(at); i++ {
		if gap, least := at[i].Sub(at[i-1]), 300*time.Millisecond<<(i-1); gap < least {
			t.Errorf("retry %d came after %v, want at least %v of backoff", i, gap, least)
		}
	}
}

// ---------------------------------------------------------------------------
// Handler failures and operator actions.

func TestHandlerFailures(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 45*time.Second)
	e.local("worker", workerOpts{})
	want := map[int64]int64{}
	for _, k := range []string{"panic", "rollback_error", "rollback_nil"} {
		want[e.enqueue(queue.EnqueueParams{Kind: k}).ID] = 1
	}
	e.wait(20*time.Second, "failed attempts to be retried until complete", func() bool {
		return scan[int](e, `SELECT count(*) FROM jobs WHERE state='completed'`) == len(want)
	})
	// rollback_nil never applied its effect if the engine completed it itself.
	// The handler said nil, so that is allowed: it must only not be lost.
	nilID := scan[int64](e, `SELECT id FROM jobs WHERE kind='rollback_nil'`)
	if scan[int](e, `SELECT count(*) FROM effects WHERE job_id=$1`, nilID) == 0 {
		e.exec(`DELETE FROM jobs WHERE id=$1`, nilID)
		delete(want, nilID)
	}
	e.checkLedger(want)

	id := e.enqueue(queue.EnqueueParams{Kind: "permanent"}).ID
	e.wait(20*time.Second, "Permanent to go straight to dead", func() bool {
		return scan[string](e, `SELECT state FROM jobs WHERE id=$1`, id) == "dead"
	})
	if job, err := e.client.Get(e.ctx, id); err != nil || job.Attempt != 1 || job.LastError == nil || !strings.Contains(*job.LastError, "no point") {
		t.Errorf("after Permanent: %+v, %v; want dead on attempt 1 with the error stored", job, err)
	}
}

func TestOperatorActionsDoNotLoseOrRepeatJobs(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 45*time.Second)
	// Cancel races with claims: a cancelled job never ran, any other did.
	ps := make([]queue.EnqueueParams, 300)
	for i := range ps {
		ps[i] = queue.EnqueueParams{Kind: "record"}
	}
	res, err := e.client.EnqueueBatch(e.ctx, ps)
	if err != nil {
		t.Fatal(err)
	}
	e.local("worker", workerOpts{Concurrency: 2})
	e.wait(20*time.Second, "the first job", func() bool { return e.events("started") > 0 })
	cancelled := map[int64]bool{}
	for _, r := range slices.Backward(res) {
		switch _, err := e.client.Cancel(e.ctx, r.Job.ID); {
		case err == nil:
			cancelled[r.Job.ID] = true
		case !errors.Is(err, queue.ErrInvalidState):
			t.Fatalf("Cancel: %v", err)
		}
	}
	e.wait(20*time.Second, "the rest to finish", func() bool {
		return scan[int](e, `SELECT count(*) FROM jobs WHERE state IN ('available','running')`) == 0
	})
	runs := map[int64]int{}
	for _, id := range column[int64](e, `SELECT job_id FROM events`) {
		runs[id]++
	}
	for _, r := range res {
		wantRuns := 1
		if cancelled[r.Job.ID] {
			wantRuns = 0
		}
		if runs[r.Job.ID] != wantRuns {
			t.Errorf("job %d: cancelled=%v but ran %d times", r.Job.ID, cancelled[r.Job.ID], runs[r.Job.ID])
		}
	}
	t.Logf("%d of %d jobs cancelled during the race", len(cancelled), len(res))
	if len(cancelled) == 0 || len(cancelled) == len(res) {
		t.Error("inconclusive: cancel and claim did not overlap")
	}

	// Many operators press retry at once: one more run with a full allowance.
	id := e.enqueue(queue.EnqueueParams{Kind: "fail", MaxAttempts: 2, Priority: 1}).ID
	dead := func() bool { return scan[string](e, `SELECT state FROM jobs WHERE id=$1`, id) == "dead" }
	e.wait(20*time.Second, "the failing job to be dead", dead)
	if _, err := e.client.Prune(e.ctx, 0, 10_000); err != nil {
		t.Fatal(err)
	}
	if n := scan[int](e, `SELECT count(*) FROM jobs`); n != 1 || !dead() {
		t.Errorf("Prune left %d jobs, want only the dead one", n)
	}
	tx, err := e.pool.Begin(e.ctx) // hold the row so that all retries queue up
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(e.ctx, `SELECT 1 FROM jobs WHERE id=$1 FOR UPDATE`, id); err != nil {
		t.Fatal(err)
	}
	var ok atomic.Int64
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			row, err := e.client.Retry(e.ctx, id)
			if err == nil {
				ok.Add(1)
				if row.State != queue.StateAvailable || row.MaxAttempts != row.Attempt+2 {
					t.Errorf("Retry returned state %s, attempt %d of %d; want available with 2 more attempts", row.State, row.Attempt, row.MaxAttempts)
				}
			} else if !errors.Is(err, queue.ErrInvalidState) {
				t.Errorf("Retry: %v", err)
			}
		})
	}
	e.wait(10*time.Second, "retries to queue up on the row", func() bool {
		return scan[int](e, `SELECT count(*) FROM pg_stat_activity WHERE application_name=$1 AND wait_event_type='Lock'`, e.schema+"_mon") >= 2
	})
	if err := tx.Commit(e.ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	e.wait(20*time.Second, "the retried job to be dead again", dead)
	if ok.Load() != 1 {
		t.Errorf("%d concurrent retries succeeded, want 1", ok.Load())
	}
	attempts := column[int](e, `SELECT attempt FROM events WHERE job_id=$1 ORDER BY id`, id)
	if !slices.Equal(attempts, []int{1, 2, 3, 4}) {
		t.Errorf("attempts %v, want 1 2 3 4: numbers must keep rising after a manual retry", attempts)
	}
}
