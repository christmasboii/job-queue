package queue

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// A worker with fast handlers can have thousands of jobs to renew or finish at
// once, while the planner's statistics still date from when nothing was
// running. A plan that compares every running job with every result then takes
// so long that the leases run out.
func TestLargeBatchesWithStaleStatistics(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	const n = 8000
	jobs := make([]EnqueueParams, n)
	for i := range jobs {
		jobs[i].Kind = "k"
	}
	if _, err := c.EnqueueBatch(ctx, jobs); err != nil {
		t.Fatal(err)
	}
	exec(t, pool, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
	exec(t, pool, `ANALYZE jobs`)

	w := newEngine(t, pool, testConfig(t), "k")
	rows, err := w.claim(ctx, n)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != n {
		t.Fatalf("claimed %d jobs, want %d", len(rows), n)
	}
	var batch []*run
	for _, row := range rows {
		r := &run{job: &Job{JobRow: row}, result: &result{op: opComplete}, started: time.Now(), leaseEnd: time.Now().Add(time.Minute)}
		r.ctx, r.cancel = context.WithCancelCause(ctx)
		r.expiry = time.AfterFunc(time.Minute, func() {})
		w.runs[r.key()] = r
		batch = append(batch, r)
	}

	// Quadratic plans take over ten seconds here, good ones a tenth of one.
	const limit = 3 * time.Second
	start := time.Now()
	if err := w.heartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > limit {
		t.Errorf("heartbeat for %d jobs took %v", n, took)
	}
	start = time.Now()
	if busy, err := w.writeResults(ctx, batch); err != nil || len(busy) > 0 {
		t.Fatalf("%d busy, %v", len(busy), err)
	}
	if took := time.Since(start); took > limit {
		t.Errorf("writing %d results took %v", n, took)
	}
	if done := count(t, pool, `SELECT count(*) FROM jobs WHERE state = 'completed'`); done != n {
		t.Errorf("%d completed, want %d", done, n)
	}
}

// Jobs whose results cannot be written yet must hold back new claims, or a
// worker with fast handlers piles up jobs that will all run again if it dies.
func TestUnwrittenResultsHoldBackClaims(t *testing.T) {
	t.Parallel()
	pool := newPool(t, func(c *pgxpool.Config) { c.MaxConns = 30 })
	c, m := NewClient(pool), &recorder{}
	cfg := testConfig(t)
	cfg.Concurrency = 1
	cfg.Metrics = m
	for range 20 {
		mustEnqueue(t, c, EnqueueParams{Kind: "k"})
	}
	claimed := func() int {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.claimed
	}
	// Each handler locks its own job in a transaction that outlives it, which
	// keeps the result from being written until that transaction ends.
	locks := make(chan pgx.Tx, 20)
	release := make(chan struct{})
	unlock := func() {
		for {
			select {
			case tx := <-locks:
				_ = tx.Rollback(context.Background())
			default:
				return
			}
		}
	}
	startWorker(t, pool, cfg, map[string]Handler{"k": func(ctx context.Context, j *Job) error {
		select {
		case <-release:
			return nil
		default:
		}
		tx, err := pool.Begin(context.WithoutCancel(ctx))
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE`, j.ID)
		locks <- tx
		return err
	}})
	t.Cleanup(unlock) // before the worker stops, which waits for the results
	eventually(t, "the limit is reached", func() bool { return claimed() >= maxUnwritten })
	time.Sleep(10 * cfg.PollInterval)
	if n := claimed(); n != maxUnwritten {
		t.Errorf("%d jobs claimed with %d results waiting", n, maxUnwritten)
	}
	close(release)
	unlock()
	eventually(t, "all jobs are done", func() bool { return m.outcome(outcomeCompleted) == 20 })
}
