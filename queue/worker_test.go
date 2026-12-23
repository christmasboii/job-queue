package queue

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestHandlerOutcomes(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, m := NewClient(pool), &recorder{}
	cfg := testConfig(t)
	cfg.Metrics = m
	startWorker(t, pool, cfg, map[string]Handler{
		"ok":        func(context.Context, *Job) error { return nil },
		"fail":      func(context.Context, *Job) error { return errors.New("bad \x00\xff " + strings.Repeat("é", 5000)) },
		"permanent": func(context.Context, *Job) error { return fmt.Errorf("wrapped: %w", Permanent(errors.New("no"))) },
		"panic":     func(context.Context, *Job) error { panic("boom") },
		"goexit":    func(context.Context, *Job) error { runtime.Goexit(); return nil },
		"second": func(_ context.Context, j *Job) error {
			if j.Attempt < 2 {
				return errors.New("not yet")
			}
			return nil
		},
	})
	for _, tc := range []struct {
		kind    string
		state   State
		attempt int
		err     string
	}{
		{"ok", StateCompleted, 1, ""},
		{"fail", StateDead, 3, "bad \uFFFD é"},
		{"permanent", StateDead, 1, "wrapped: no"},
		{"panic", StateDead, 3, "panic: boom\n"},
		{"goexit", StateDead, 3, "handler exited"},
		{"second", StateCompleted, 2, "not yet"},
	} {
		j := waitState(t, c, mustEnqueue(t, c, EnqueueParams{Kind: tc.kind, MaxAttempts: 3}).ID, tc.state)
		if j.Attempt != tc.attempt || j.FinishedAt == nil || j.LeaseExpiresAt != nil {
			t.Errorf("%s: %+v", tc.kind, j)
		}
		got := ""
		if j.LastError != nil {
			got = *j.LastError
		}
		if !strings.HasPrefix(got, tc.err) || (tc.err == "") != (got == "") || len(got) > maxErrorLen+3 {
			t.Errorf("%s: last error %q", tc.kind, got)
		}
	}
	eventually(t, "all outcomes are counted", func() bool {
		return m.outcome(outcomeCompleted) == 2 && m.outcome(outcomeDead) == 4 && m.outcome(outcomeRetried) == 7
	})
	if n := m.outcome(outcomeLeaseLost); n != 0 {
		t.Errorf("%d leases lost", n)
	}
	if Permanent(nil) != nil {
		t.Error("Permanent(nil) is not nil")
	}
}

func TestCompleteTx(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	exec(t, pool, `CREATE TABLE effects (job bigint)`)
	c, m := NewClient(pool), &recorder{}
	cfg := testConfig(t)
	cfg.Lease = time.Second
	cfg.Metrics = m
	work := func(ctx context.Context, j *Job, commit bool) error {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(context.WithoutCancel(ctx))
		if _, err := tx.Exec(ctx, `INSERT INTO effects VALUES ($1)`, j.ID); err != nil {
			return err
		}
		if err := j.CompleteTx(ctx, tx); err != nil || !commit {
			return err
		}
		return tx.Commit(ctx)
	}
	startWorker(t, pool, cfg, map[string]Handler{
		"commit": func(ctx context.Context, j *Job) error { return work(ctx, j, true) },
		"rollback once, then nil": func(ctx context.Context, j *Job) error {
			return work(ctx, j, j.Attempt > 1)
		},
		"commit, then error": func(ctx context.Context, j *Job) error {
			return errors.Join(work(ctx, j, true), errors.New("too late to matter"))
		},
		"commit, then carry on": func(ctx context.Context, j *Job) error {
			if err := work(ctx, j, true); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				t.Error("cancelled after its own completion")
			case <-time.After(3 * cfg.Lease):
			}
			return nil
		},
	})
	for kind, attempt := range map[string]int{
		"commit": 1, "rollback once, then nil": 2, "commit, then error": 1, "commit, then carry on": 1,
	} {
		j := waitState(t, c, mustEnqueue(t, c, EnqueueParams{Kind: kind}).ID, StateCompleted)
		if n := count(t, pool, `SELECT count(*) FROM effects WHERE job = $1`, j.ID); n != 1 || j.Attempt != attempt {
			t.Errorf("%s: %d effects, attempt %d", kind, n, j.Attempt)
		}
	}
	eventually(t, "all outcomes are counted", func() bool { return m.outcome(outcomeCompleted) == 4 })
	if m.outcome(outcomeRetried) != 1 || m.outcome(outcomeLeaseLost) != 0 {
		t.Errorf("outcomes %v", m.outcomes)
	}
}

// A transaction open after CompleteTx, by a handler still running or by one that
// forgot it, holds a lock on its job. That must neither lose the job nor stall
// the worker's other jobs.
func TestOpenCompleteTxBlocksNobody(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, m := NewClient(pool), &recorder{}
	cfg := testConfig(t)
	cfg.Lease = 300 * time.Millisecond
	cfg.Metrics = m
	hold := 4 * cfg.Lease
	leaked := make(chan error, 1)
	startWorker(t, pool, cfg, map[string]Handler{
		"tx": func(ctx context.Context, j *Job) error {
			return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				if err := j.CompleteTx(ctx, tx); err != nil {
					return err
				}
				time.Sleep(hold)
				return ctx.Err()
			})
		},
		"leaky": func(ctx context.Context, j *Job) error {
			tx, err := pool.Begin(context.WithoutCancel(ctx))
			if err != nil {
				return err
			}
			time.AfterFunc(hold, func() { leaked <- tx.Commit(context.Background()) })
			return j.CompleteTx(ctx, tx)
		},
		"slow":  func(ctx context.Context, _ *Job) error { time.Sleep(hold); return ctx.Err() },
		"quick": func(context.Context, *Job) error { return nil },
	})
	tx := mustEnqueue(t, c, EnqueueParams{Kind: "tx"})
	leaky := mustEnqueue(t, c, EnqueueParams{Kind: "leaky"})
	slow := mustEnqueue(t, c, EnqueueParams{Kind: "slow"})
	for _, j := range []JobRow{tx, leaky, slow} {
		waitState(t, c, j.ID, StateRunning)
	}
	waitState(t, c, mustEnqueue(t, c, EnqueueParams{Kind: "quick"}).ID, StateCompleted)
	if s := mustGet(t, c, tx.ID).State; s != StateRunning {
		t.Fatalf("transaction ended before the quick job did: %s", s)
	}
	if err := receive(t, leaked, "the forgotten transaction"); err != nil {
		t.Error(err)
	}
	for _, id := range []int64{tx.ID, leaky.ID, slow.ID} {
		if j := waitState(t, c, id, StateCompleted); j.Attempt != 1 {
			t.Errorf("%s job took %d attempts", j.Kind, j.Attempt)
		}
	}
	if m.reaped != 0 {
		t.Errorf("%d jobs reaped", m.reaped)
	}
}

func TestReaper(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, m := NewClient(pool), &recorder{}
	cfg := testConfig(t)
	cfg.Metrics = m
	spare := mustEnqueue(t, c, EnqueueParams{Kind: "k", MaxAttempts: 2})
	spent := mustEnqueue(t, c, EnqueueParams{Kind: "k", MaxAttempts: 1})

	crashed := testConfig(t)
	crashed.ID = "crashed"
	if got, err := newEngine(t, pool, crashed, "k").claim(t.Context(), 2); err != nil || len(got) != 2 {
		t.Fatalf("%v %v", got, err)
	}
	exec(t, pool, `UPDATE jobs SET lease_expires_at = now() - interval '1 second'`)
	startWorker(t, pool, cfg, map[string]Handler{"k": func(context.Context, *Job) error { return nil }})
	if j := waitState(t, c, spare.ID, StateCompleted); j.Attempt != 2 {
		t.Errorf("recovered job completed at attempt %d", j.Attempt)
	}
	j := waitState(t, c, spent.ID, StateDead)
	if j.FinishedAt == nil || !strings.Contains(*j.LastError, "worker crashed") {
		t.Errorf("reaped to dead as %+v", j)
	}
	eventually(t, "both are counted", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.reaped == 1 && m.reapedDead == 1
	})
}

func TestHeartbeatKeepsLongJob(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	cfg := testConfig(t)
	cfg.Lease = 300 * time.Millisecond
	startWorker(t, pool, cfg, map[string]Handler{"k": func(ctx context.Context, _ *Job) error {
		time.Sleep(5 * cfg.Lease)
		return ctx.Err()
	}})
	if j := waitState(t, c, mustEnqueue(t, c, EnqueueParams{Kind: "k"}).ID, StateCompleted); j.Attempt != 1 {
		t.Errorf("took %d attempts", j.Attempt)
	}
}

func TestLostJobIsCancelled(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, m := NewClient(pool), &recorder{}
	cfg := testConfig(t)
	cfg.Lease = 600 * time.Millisecond
	cfg.Metrics = m
	started, cause := make(chan int, 10), make(chan error, 10)
	startWorker(t, pool, cfg, map[string]Handler{"k": func(ctx context.Context, j *Job) error {
		started <- j.Attempt
		if j.Attempt > 1 {
			return nil
		}
		<-ctx.Done()
		cause <- context.Cause(ctx)
		return nil // a zombie's success must not count
	}})
	j := mustEnqueue(t, c, EnqueueParams{Kind: "k"})
	receive(t, started, "the first attempt")
	exec(t, pool, `UPDATE jobs SET state = 'available', lease_expires_at = NULL WHERE id = $1`, j.ID)
	if err := receive(t, cause, "cancellation"); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("cancelled because of %v", err)
	}
	if j := waitState(t, c, j.ID, StateCompleted); j.Attempt != 2 {
		t.Errorf("completed by attempt %d", j.Attempt)
	}
	eventually(t, "both outcomes are counted", func() bool {
		return m.outcome(outcomeLeaseLost) == 1 && m.outcome(outcomeCompleted) == 1
	})
}

// breaker cuts a pool, and workers made from it, off from the database.
type breaker struct {
	mu    sync.Mutex
	open  bool
	conns []net.Conn
}

func (b *breaker) install(cfg *pgxpool.Config) {
	dial := cfg.ConnConfig.DialFunc
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.open {
			conn.Close()
			return nil, errors.New("network is down")
		}
		b.conns = append(b.conns, conn)
		return conn, nil
	}
}

func (b *breaker) set(open bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.open = open
	if open {
		for _, c := range b.conns {
			c.Close()
		}
		b.conns = nil
	}
}

func TestOutageLongerThanLease(t *testing.T) {
	t.Parallel()
	var b breaker
	pool := newPool(t, b.install)
	c := NewClient(pool)
	cfg := testConfig(t)
	cfg.Lease = 500 * time.Millisecond
	started, cause := make(chan struct{}, 10), make(chan error, 10)
	startWorker(t, pool, cfg, map[string]Handler{"k": func(ctx context.Context, j *Job) error {
		started <- struct{}{}
		if j.Attempt > 1 {
			return nil
		}
		<-ctx.Done()
		cause <- context.Cause(ctx)
		return ctx.Err()
	}})
	j := mustEnqueue(t, c, EnqueueParams{Kind: "k"})
	receive(t, started, "the handler")
	cut := time.Now()
	b.set(true)
	err := receive(t, cause, "cancellation")
	if took := time.Since(cut); !errors.Is(err, ErrLeaseLost) || took > cfg.Lease+200*time.Millisecond {
		t.Errorf("cancelled after %v because of %v", took, err)
	}
	b.set(false)
	pool.Reset()
	waitState(t, c, j.ID, StateCompleted)
}

func TestCompletionSurvivesOutage(t *testing.T) {
	t.Parallel()
	var b breaker
	pool := newPool(t, b.install)
	c, m := NewClient(pool), &recorder{}
	cfg := testConfig(t)
	cfg.Metrics = m
	var failedWrites, runs atomic.Int32
	cfg.OnError = func(err error) {
		if strings.Contains(err.Error(), "job results") {
			failedWrites.Add(1)
		}
	}
	started, release := make(chan struct{}), make(chan struct{})
	startWorker(t, pool, cfg, map[string]Handler{"k": func(context.Context, *Job) error {
		runs.Add(1)
		started <- struct{}{}
		<-release
		return nil
	}})
	j := mustEnqueue(t, c, EnqueueParams{Kind: "k"})
	receive(t, started, "the handler")
	b.set(true)
	close(release)
	eventually(t, "a completion has failed", func() bool { return failedWrites.Load() > 0 })
	b.set(false)
	pool.Reset()
	if j = waitState(t, c, j.ID, StateCompleted); j.Attempt != 1 || runs.Load() != 1 {
		t.Errorf("attempt %d, %d runs", j.Attempt, runs.Load())
	}
	eventually(t, "the completion is counted", func() bool { return m.outcome(outcomeCompleted) == 1 })
}

// A result whose write committed but whose answer was lost is sent again. The
// second answer has to be read as success.
func TestResendAfterLostAnswer(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, m := NewClient(pool), &recorder{}
	cfg := testConfig(t)
	cfg.Metrics = m
	w := newEngine(t, pool, cfg, "k")
	for op, outcome := range map[string]string{opComplete: outcomeCompleted, opFail: outcomeRetried, opKill: outcomeDead} {
		mustEnqueue(t, c, EnqueueParams{Queue: DefaultQueue, Kind: "k"})
		job := claimOne(t, w)
		for range 2 {
			r := &run{job: job, cancel: func(error) {}, expiry: time.NewTimer(0), result: &result{op: op, unsure: true}}
			if _, err := w.writeResults(t.Context(), []*run{r}); err != nil {
				t.Fatal(err)
			}
		}
		if n := m.outcome(outcome); n != 2 {
			t.Errorf("%s: outcomes %v", op, m.outcomes)
		}
		exec(t, pool, `DELETE FROM jobs`)
	}
}

func TestSurvivesTerminatedConnections(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	var handled sync.Map
	startWorker(t, pool, testConfig(t), map[string]Handler{"k": func(_ context.Context, j *Job) error {
		handled.Store(j.ID, true)
		time.Sleep(time.Millisecond)
		return nil
	}})
	const jobs = 2000
	if _, err := c.EnqueueBatch(t.Context(), manyJobs(jobs)); err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.ConnectConfig(t.Context(), adminConfig(pool))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	killed := 0
	for range 3 {
		var n int
		if err := admin.QueryRow(t.Context(), `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
			WHERE application_name = $1`, pool.Config().ConnConfig.RuntimeParams["application_name"]).Scan(&n); err != nil {
			t.Fatal(err)
		}
		killed += n
		time.Sleep(50 * time.Millisecond)
	}
	if killed == 0 {
		t.Fatal("no connection was terminated")
	}
	// A claim that committed just as its connection died is only recovered when
	// its lease runs out. Expire those instead of waiting 30 seconds.
	eventually(t, "all jobs are completed", func() bool {
		if _, err := admin.Exec(t.Context(), `UPDATE jobs SET lease_expires_at = now() WHERE state = 'running'
			AND started_at < now() - interval '2 seconds'`); err != nil {
			t.Fatal(err)
		}
		var left int
		if err := admin.QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE state <> 'completed'`).Scan(&left); err != nil {
			t.Fatal(err)
		}
		return left == 0
	})
	n := 0
	handled.Range(func(_, _ any) bool { n++; return true })
	if n != jobs {
		t.Errorf("handled %d of %d jobs", n, jobs)
	}
	// The worker still serves new jobs. (The client's pool may hold a killed
	// connection, which would be an error for Enqueue's caller, not the worker's.)
	pool.Reset()
	waitState(t, c, mustEnqueue(t, c, EnqueueParams{Kind: "k"}).ID, StateCompleted)
}

func adminConfig(pool *pgxpool.Pool) *pgx.ConnConfig {
	cfg := pool.Config().ConnConfig
	cfg.RuntimeParams["application_name"] = "admin"
	return cfg
}

// With a poll interval of an hour, only notifications can wake the worker.
func TestNotificationsWakeWorker(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	cfg := testConfig(t)
	cfg.PollInterval = time.Hour
	startWorker(t, pool, cfg, map[string]Handler{"k": func(context.Context, *Job) error { return nil }})
	listening := func() int {
		return count(t, pool, `SELECT count(*) FROM pg_stat_activity
			WHERE application_name = current_setting('application_name') AND query LIKE 'LISTEN%'`)
	}
	eventually(t, "the worker listens", func() bool { return listening() == 1 })

	enqueue := map[string]func() JobRow{
		"Enqueue": func() JobRow { return mustEnqueue(t, c, EnqueueParams{Kind: "k"}) },
		"EnqueueTx": func() (j JobRow) {
			err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				res, err := c.EnqueueTx(ctx, tx, EnqueueParams{Kind: "k"})
				j = res.Job
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			return j
		},
		"Retry": func() JobRow {
			j := mustEnqueue(t, c, EnqueueParams{Kind: "k", RunAt: time.Now().Add(time.Hour)})
			if _, err := c.Cancel(ctx, j.ID); err != nil {
				t.Fatal(err)
			}
			j, err := c.Retry(ctx, j.ID)
			if err != nil {
				t.Fatal(err)
			}
			return j
		},
	}
	for name, f := range enqueue {
		for range 5 {
			j := waitState(t, c, f().ID, StateCompleted)
			t.Logf("%s: picked up after %v", name, j.StartedAt.Sub(j.RunAt))
		}
	}
	// Bursts from many callers share notifications; none may be forgotten.
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			for range 20 {
				if _, err := c.Enqueue(ctx, EnqueueParams{Kind: "k"}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	eventually(t, "the burst is done", func() bool {
		return count(t, pool, `SELECT count(*) FROM jobs WHERE state <> 'completed'`) == 0
	})
}

func TestDrainLetsHandlersFinish(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	started, release := make(chan struct{}), make(chan struct{})
	stop := startWorker(t, pool, testConfig(t), map[string]Handler{"k": func(ctx context.Context, _ *Job) error {
		started <- struct{}{}
		<-release
		return ctx.Err()
	}})
	first := mustEnqueue(t, c, EnqueueParams{Kind: "k"})
	receive(t, started, "the handler")
	stopped := make(chan struct{})
	go func() { stop(); close(stopped) }()
	second := mustEnqueue(t, c, EnqueueParams{Kind: "k", RunAt: time.Now().Add(100 * time.Millisecond)})
	time.Sleep(200 * time.Millisecond) // time for a worker that still claims to take it
	close(release)
	receive(t, stopped, "Run")
	if j := mustGet(t, c, first.ID); j.State != StateCompleted {
		t.Errorf("the running job ended up %s", j.State)
	}
	if j := mustGet(t, c, second.ID); j.State != StateAvailable || j.Attempt != 0 {
		t.Errorf("claimed after the stop: %+v", j)
	}
}

func TestDrainTimeoutReleasesJobs(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, m := NewClient(pool), &recorder{}
	cfg := testConfig(t)
	cfg.DrainTimeout = 50 * time.Millisecond
	cfg.Metrics = m
	started, never := make(chan struct{}), make(chan struct{})
	defer close(never)
	stop := startWorker(t, pool, cfg, map[string]Handler{
		"polite":   func(ctx context.Context, _ *Job) error { started <- struct{}{}; <-ctx.Done(); return ctx.Err() },
		"stubborn": func(context.Context, *Job) error { started <- struct{}{}; <-never; return nil },
	})
	var ids []int64
	for _, kind := range []string{"polite", "stubborn"} {
		ids = append(ids, mustEnqueue(t, c, EnqueueParams{Kind: kind, MaxAttempts: 1}).ID)
		receive(t, started, kind)
	}
	stop()
	for _, id := range ids {
		if j := mustGet(t, c, id); j.State != StateAvailable || j.Attempt != 1 || j.MaxAttempts != 2 {
			t.Errorf("%s job was left as %+v", j.Kind, j)
		}
	}
	if m.outcome(outcomeRetried) != 2 {
		t.Errorf("outcomes %v", m.outcomes)
	}
	ok := func(context.Context, *Job) error { return nil }
	startWorker(t, pool, testConfig(t), map[string]Handler{"polite": ok, "stubborn": ok})
	for _, id := range ids {
		waitState(t, c, id, StateCompleted)
	}
}

// Workers stopped in the middle of claiming must leave nothing running.
func TestStopStrandsNothing(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	if _, err := NewClient(pool).EnqueueBatch(t.Context(), manyJobs(20000)); err != nil {
		t.Fatal(err)
	}
	for i := range 15 {
		cfg := testConfig(t)
		cfg.Concurrency = 20
		var ran atomic.Int32
		stop := startWorker(t, pool, cfg, map[string]Handler{"k": func(context.Context, *Job) error {
			ran.Add(1)
			return nil
		}})
		eventually(t, "the worker is busy", func() bool { return ran.Load() > 0 })
		time.Sleep(time.Duration(i) * time.Millisecond) // vary where in a claim the stop lands
		stop()
		if n := count(t, pool, `SELECT count(*) FROM jobs WHERE state = 'running'`); n != 0 {
			t.Fatalf("round %d left %d jobs running", i, n)
		}
	}
	if n := count(t, pool, `SELECT count(*) FROM jobs WHERE state = 'available'`); n == 0 {
		t.Error("ran out of jobs: the last rounds tested nothing")
	}
	if n := count(t, pool, `SELECT count(*) FROM jobs WHERE state NOT IN ('available', 'completed')`); n != 0 {
		t.Errorf("%d jobs neither done nor available", n)
	}
}

func TestStopDuringOutage(t *testing.T) {
	t.Parallel()
	var b breaker
	pool := newPool(t, b.install)
	cfg := testConfig(t)
	cfg.Lease = 500 * time.Millisecond
	started := make(chan struct{})
	stop := startWorker(t, pool, cfg, map[string]Handler{"k": func(ctx context.Context, _ *Job) error {
		started <- struct{}{}
		<-ctx.Done()
		return nil
	}})
	mustEnqueue(t, NewClient(pool), EnqueueParams{Kind: "k"})
	receive(t, started, "the handler")
	b.set(true)
	stopped := make(chan struct{})
	go func() { stop(); close(stopped) }()
	receive(t, stopped, "Run to give up")
	b.set(false)
	pool.Reset()
}

// Handlers that hold every connection of the application's pool must not cost
// the worker its leases.
func TestHandlersCannotStarveHeartbeats(t *testing.T) {
	t.Parallel()
	pool := newPool(t, func(c *pgxpool.Config) { c.MaxConns = 2 })
	c := NewClient(pool)
	cfg := testConfig(t)
	cfg.Lease = 300 * time.Millisecond
	started := make(chan struct{}, 2)
	startWorker(t, pool, cfg, map[string]Handler{"k": func(ctx context.Context, _ *Job) error {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		defer conn.Release()
		started <- struct{}{}
		time.Sleep(4 * cfg.Lease)
		return ctx.Err()
	}})
	res, err := c.EnqueueBatch(t.Context(), []EnqueueParams{{Kind: "k"}, {Kind: "k"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range res {
		if j := waitState(t, c, r.Job.ID, StateCompleted); j.Attempt != 1 {
			t.Errorf("took %d attempts", j.Attempt)
		}
	}
}

// A handler that returns and leaves its transaction open keeps its job locked
// for as long as the process lives. Stopping must not wait for that.
func TestStopWithForgottenTransaction(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, m := NewClient(pool), &recorder{}
	cfg := testConfig(t)
	cfg.Lease = 500 * time.Millisecond
	cfg.Metrics = m
	forgotten := make(chan pgx.Tx, 1)
	stop := startWorker(t, pool, cfg, map[string]Handler{"k": func(ctx context.Context, j *Job) error {
		if j.Attempt > 1 {
			return nil
		}
		tx, err := pool.Begin(context.WithoutCancel(ctx))
		if err != nil {
			return err
		}
		err = j.CompleteTx(ctx, tx)
		forgotten <- tx
		return err
	}})
	id := mustEnqueue(t, c, EnqueueParams{Kind: "k"}).ID
	tx := receive(t, forgotten, "the handler")
	stopped := make(chan bool, 1)
	go func() { stop(); stopped <- true }()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Error("Run still waits for the forgotten transaction")
	}
	if err := tx.Rollback(context.Background()); err != nil {
		t.Error(err)
	}
	if m.outcome(outcomeLeaseLost) != 1 {
		t.Errorf("outcomes %v", m.outcomes)
	}
	cfg.Metrics = nil
	startWorker(t, pool, cfg, map[string]Handler{"k": func(context.Context, *Job) error { return nil }})
	if j := waitState(t, c, id, StateCompleted); j.Attempt != 2 {
		t.Errorf("completed at attempt %d, want 2", j.Attempt)
	}
}

// Heartbeats can go on renewing leases while the results themselves are refused.
// That must not keep Run waiting either.
func TestStopWhenResultsAreRefused(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	exec(t, pool, `CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'refused'; END $$`)
	exec(t, pool, `CREATE TRIGGER refuse BEFORE UPDATE ON jobs FOR EACH ROW WHEN (NEW.state = 'completed') EXECUTE FUNCTION refuse()`)
	cfg := testConfig(t)
	cfg.Lease = 500 * time.Millisecond
	ran := make(chan bool, 10)
	stop := startWorker(t, pool, cfg, map[string]Handler{"k": func(context.Context, *Job) error {
		ran <- true
		return nil
	}})
	mustEnqueue(t, c, EnqueueParams{Kind: "k"})
	receive(t, ran, "the handler")
	stopped := make(chan bool, 1)
	go func() { stop(); stopped <- true }()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Error("Run still waits for a result that is refused")
	}
	exec(t, pool, `DROP TRIGGER refuse ON jobs`) // lets a Run that still waits return
}

// The reaper's statement has a deadline. On a database too slow to reap a full
// batch within it, smaller batches must still get through.
func TestReaperOnSlowDatabase(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	const n = 400
	exec(t, pool, `INSERT INTO jobs (queue, kind, payload, priority, state, attempt, max_attempts, allowance, run_at, lease_expires_at)
		SELECT 'default', 'other', '{}', 0, 'running', 1, 5, 5, now(), now() - interval '1 hour' FROM generate_series(1, $1::int)`, n)
	exec(t, pool, `CREATE FUNCTION slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.004); RETURN NEW; END $$`)
	exec(t, pool, `CREATE TRIGGER slow BEFORE UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION slow()`)
	cfg := testConfig(t)
	cfg.Lease = time.Second // a deadline of one second, for work that takes at least 1.6
	startWorker(t, pool, cfg, map[string]Handler{"k": func(context.Context, *Job) error { return nil }})
	eventually(t, "all are reaped", func() bool {
		return count(t, pool, `SELECT count(*) FROM jobs WHERE state = 'available'`) == n
	})
}

// A worker whose handlers leak transactions stops claiming in the end. It has
// to say why long before anyone stops it.
func TestForgottenTransactionIsReported(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	cfg := testConfig(t)
	cfg.Lease = 500 * time.Millisecond
	reports := make(chan error, 100)
	cfg.OnError = func(err error) { reports <- err }
	forgotten := make(chan pgx.Tx, 1)
	startWorker(t, pool, cfg, map[string]Handler{"k": func(ctx context.Context, j *Job) error {
		tx, err := pool.Begin(context.WithoutCancel(ctx))
		if err != nil {
			return err
		}
		err = j.CompleteTx(ctx, tx)
		forgotten <- tx
		return err
	}})
	mustEnqueue(t, NewClient(pool), EnqueueParams{Kind: "k"})
	tx := receive(t, forgotten, "the handler")
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if err := receive(t, reports, "a report"); !strings.Contains(err.Error(), "1 finished jobs are locked by open transactions") {
		t.Error(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Error(err)
	}
}

// After an outage has made the reaper's batches small, a backlog is still
// reaped in one pass, with batches that grow back.
func TestReaperRecoversItsPace(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	const n = 2500
	exec(t, pool, `INSERT INTO jobs (queue, kind, payload, priority, state, attempt, max_attempts, allowance, run_at, lease_expires_at)
		SELECT 'default', 'other', '{}', 0, 'running', 1, 5, 5, now(), now() - interval '1 hour' FROM generate_series(1, $1::int)`, n)
	// The first three statements run into the deadline. A sequence keeps count
	// although they are rolled back.
	exec(t, pool, `CREATE SEQUENCE calls`)
	exec(t, pool, `CREATE FUNCTION slow() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF nextval('calls') <= 3 THEN PERFORM pg_sleep(5); END IF; RETURN NULL; END $$`)
	exec(t, pool, `CREATE TRIGGER slow BEFORE UPDATE ON jobs FOR EACH STATEMENT EXECUTE FUNCTION slow()`)
	cfg := testConfig(t)
	cfg.Lease = time.Second
	cfg.ReapInterval = time.Hour
	w := newEngine(t, pool, cfg, "k")
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); w.reapLoop(ctx) }()
	eventually(t, "all are reaped", func() bool {
		return count(t, pool, `SELECT count(*) FROM jobs WHERE state = 'available'`) == n
	})
	cancel()
	<-done
	// 125, 250, 500, 1000 and the rest. Batches stuck at 125 would take 20.
	if calls := count(t, pool, `SELECT last_value FROM calls`); calls > 3+6 {
		t.Errorf("%d statements", calls)
	}
}
