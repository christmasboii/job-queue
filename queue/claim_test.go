package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func manyJobs(n int) []EnqueueParams {
	ps := make([]EnqueueParams, n)
	for i := range ps {
		ps[i] = EnqueueParams{Kind: "k", Priority: int16(i % 3)}
	}
	return ps
}

func TestConcurrentClaimsNeverOverlap(t *testing.T) {
	t.Parallel()
	pool := newPool(t, func(c *pgxpool.Config) { c.MaxConns = 8 })
	const jobs = 1000
	if _, err := NewClient(pool).EnqueueBatch(t.Context(), manyJobs(jobs)); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	seen := map[int64]bool{}
	var wg sync.WaitGroup
	for range 8 {
		w := newEngine(t, pool, testConfig(t), "k")
		wg.Go(func() {
			for {
				got, err := w.claim(t.Context(), 7)
				if err != nil {
					t.Error(err)
					return
				}
				if len(got) > 7 {
					t.Errorf("claimed %d jobs with limit 7", len(got))
				}
				mu.Lock()
				for _, j := range got {
					if seen[j.ID] || j.Attempt != 1 {
						t.Errorf("job %d claimed twice", j.ID)
					}
					seen[j.ID] = true
				}
				all := len(seen) == jobs
				mu.Unlock()
				if all {
					return
				}
			}
		})
	}
	wg.Wait()
}

// A claim must take no more locks than jobs, or concurrent claims would miss
// jobs that are free.
func TestClaimLocksOnlyWhatItTakes(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	cfg := testConfig(t)
	cfg.Queues = []string{"a", "b"}
	for _, q := range cfg.Queues {
		for _, p := range []int16{0, 1, 2} {
			mustEnqueue(t, c, EnqueueParams{Queue: q, Kind: "k", Priority: p})
			mustEnqueue(t, c, EnqueueParams{Queue: q, Kind: "k", Priority: p})
		}
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, claimSQL, cfg.Queues, []string{"k"}, 3, "w", 30.0)
	if err != nil || tag.RowsAffected() != 3 {
		t.Fatalf("claimed %v, %v", tag, err)
	}
	if got, err := newEngine(t, pool, cfg, "k").claim(ctx, 100); err != nil || len(got) != 9 {
		t.Errorf("another worker got %d of the 9 free jobs, %v", len(got), err)
	}
}

func TestClaimOrderAndFilters(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	past := time.Now().Add(-time.Hour)
	low := mustEnqueue(t, c, EnqueueParams{Queue: "a", Kind: "k", Priority: 1, RunAt: past})
	second := mustEnqueue(t, c, EnqueueParams{Queue: "b", Kind: "k", Priority: 5})
	first := mustEnqueue(t, c, EnqueueParams{Queue: "b", Kind: "k", Priority: 5, RunAt: past})
	mid := mustEnqueue(t, c, EnqueueParams{Queue: "a", Kind: "k", Priority: 3})
	mustEnqueue(t, c, EnqueueParams{Queue: "a", Kind: "k", Priority: 9, RunAt: time.Now().Add(time.Hour)})
	mustEnqueue(t, c, EnqueueParams{Queue: "a", Kind: "unknown", Priority: 9})
	mustEnqueue(t, c, EnqueueParams{Queue: "c", Kind: "k", Priority: 9})

	cfg := testConfig(t)
	cfg.Queues = []string{"a", "b", "a"}
	w := newEngine(t, pool, cfg, "k")
	for _, want := range []JobRow{first, second, mid, low} {
		if got := claimOne(t, w); got.ID != want.ID {
			t.Errorf("claimed job %d, want %d", got.ID, want.ID)
		}
	}
	if rest, err := w.claim(t.Context(), 10); err != nil || len(rest) != 0 {
		t.Errorf("claimed %v, %v: not due, of an unknown kind, or in another queue", rest, err)
	}
}

func TestEqualPriorityQueuesShareAWorker(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	var ps []EnqueueParams
	for range 60 {
		ps = append(ps, EnqueueParams{Queue: "a", Kind: "k"}, EnqueueParams{Queue: "b", Kind: "k"})
	}
	if _, err := c.EnqueueBatch(ctx, ps); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	cfg.Queues = []string{"a", "b"}
	w := newEngine(t, pool, cfg, "k")
	got := map[string]int{}
	for range 40 { // one queue starved by chance: 2^-39
		got[claimOne(t, w).Queue]++
	}
	if len(got) != 2 {
		t.Errorf("claims by queue: %v", got)
	}
}

func TestDelayedJobIsNotEarly(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	startWorker(t, pool, testConfig(t), map[string]Handler{"k": func(context.Context, *Job) error { return nil }})
	j := mustEnqueue(t, c, EnqueueParams{Kind: "k", RunAt: time.Now().Add(400 * time.Millisecond)})
	j = waitState(t, c, j.ID, StateCompleted)
	if j.StartedAt.Before(j.RunAt) {
		t.Errorf("started %v before run_at", j.RunAt.Sub(*j.StartedAt))
	}
}

// The claim has to stay on its index whatever else is in the table: finished
// history, a due backlog, and jobs of high priority scheduled for later.
func TestClaimPlanWithLargeTable(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	ctx := t.Context()
	conn, err := newEngine(t, pool, testConfig(t)).db.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	const execute = `EXECUTE claim ('{default,other}', '{k}', 10, 'w', 30)`
	for _, sql := range []string{"PREPARE claim AS " + claimSQL, execute} { // plan it on an empty table
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	fill := func(n int, state string, priority int, due string) {
		exec(t, pool, `INSERT INTO jobs (queue, kind, payload, priority, state, max_attempts, allowance, run_at)
			SELECT 'default', 'k', '{}', $3::int + i % 2, $2, 5, 5, now() + $4::text::interval
			FROM generate_series(1, $1::int) i`, n, state, priority, due)
	}
	fill(120_000, "completed", 0, "-1 hour")
	fill(110_000, "available", 0, "-1 minute")
	fill(110_000, "available", 5, "1 hour")

	check := func(when string) {
		rows, err := conn.Query(ctx, `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) `+execute, pgx.QueryExecModeExec)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		var top []struct {
			Plan struct {
				Hit  int `json:"Shared Hit Blocks"`
				Read int `json:"Shared Read Blocks"`
			}
		}
		if err := json.Unmarshal([]byte(plan), &top); err != nil {
			t.Fatal(err)
		}
		blocks := top[0].Plan.Hit + top[0].Plan.Read
		t.Logf("%s: %d blocks", when, blocks)
		if !strings.Contains(plan, `"jobs_claim"`) || strings.Contains(plan, "Seq Scan") || strings.Contains(plan, `"JIT"`) || blocks > 1000 {
			t.Errorf("%s: claim read %d blocks with plan %s", when, blocks, plan)
		}
	}
	check("before ANALYZE")
	exec(t, pool, `ANALYZE jobs`)
	check("after ANALYZE")
}

func TestFencing(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	m := &recorder{}
	cfg := testConfig(t)
	cfg.Metrics = m
	w := newEngine(t, pool, cfg, "k")
	id := mustEnqueue(t, c, EnqueueParams{Kind: "k", MaxAttempts: 1}).ID

	zombie := claimOne(t, w)
	exec(t, pool, `UPDATE jobs SET state = 'dead', lease_expires_at = NULL WHERE id = $1`, id)
	if _, err := c.Retry(ctx, id); err != nil {
		t.Fatal(err)
	}
	owner := claimOne(t, w)
	if owner.ID != id || owner.Attempt != zombie.Attempt+1 {
		t.Fatalf("second claim: %+v", owner.JobRow)
	}

	want := mustGet(t, c, id)
	for i, op := range []string{opComplete, opFail, opKill, opRelease} {
		r := &run{job: zombie, cancel: func(error) {}, expiry: time.NewTimer(0), result: &result{op: op, err: "zombie"}}
		if busy, err := w.writeResults(ctx, []*run{r}); err != nil || len(busy) != 0 {
			t.Fatalf("%s: %v %v", op, busy, err)
		}
		if n := m.outcome(outcomeLeaseLost); n != i+1 {
			t.Errorf("%s: lease_lost reported %d times", op, n)
		}
	}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return zombie.CompleteTx(ctx, tx) })
	if !errors.Is(err, ErrLeaseLost) {
		t.Errorf("CompleteTx by a zombie: %v", err)
	}
	w.runs[runKey{id, zombie.Attempt}] = &run{job: zombie, cancel: func(error) {}, expiry: time.NewTimer(0)}
	if err := w.heartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, c, id); fmt.Sprint(got.State, got.Attempt, *got.LeaseExpiresAt) != fmt.Sprint(want.State, want.Attempt, *want.LeaseExpiresAt) {
		t.Errorf("a zombie changed the job: %+v", got)
	}
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return owner.CompleteTx(ctx, tx) }); err != nil {
		t.Errorf("CompleteTx by the owner: %v", err)
	}
}

func TestBackoffBounds(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	cfg := testConfig(t)
	cfg.BackoffBase, cfg.BackoffMax = 10*time.Second, 60*time.Second
	w := newEngine(t, pool, cfg, "k")
	const jobs = 40
	for _, tc := range []struct {
		attempt, maxAttempts int // allowance is 100
		full                 time.Duration
	}{
		{1, 100, 10 * time.Second}, {2, 100, 20 * time.Second}, {3, 100, 40 * time.Second},
		{4, 100, 60 * time.Second}, {99, 100, 60 * time.Second},
		{51, 150, 10 * time.Second}, // first attempt after a manual retry at 50
	} {
		exec(t, pool, `DELETE FROM jobs`)
		ps := manyJobs(jobs)
		for i := range ps {
			ps[i].MaxAttempts = 100
		}
		if _, err := c.EnqueueBatch(ctx, ps); err != nil {
			t.Fatal(err)
		}
		exec(t, pool, `UPDATE jobs SET attempt = $1, max_attempts = $2`, tc.attempt-1, tc.maxAttempts)
		rows, err := w.claim(ctx, jobs)
		if err != nil {
			t.Fatal(err)
		}
		var now time.Time
		if err := pool.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			t.Fatal(err)
		}
		var batch []*run
		for _, row := range rows {
			batch = append(batch, &run{job: &Job{JobRow: row}, cancel: func(error) {}, expiry: time.NewTimer(0), result: &result{op: opFail, err: "x"}})
		}
		if _, err := w.writeResults(ctx, batch); err != nil {
			t.Fatal(err)
		}
		after, err := c.List(ctx, ListFilter{State: StateAvailable})
		if err != nil || len(after) != jobs {
			t.Fatalf("%d jobs back, %v", len(after), err)
		}
		var delays []time.Duration
		for _, j := range after {
			delays = append(delays, j.RunAt.Sub(now))
		}
		lo, hi := slices.Min(delays), slices.Max(delays)
		if slack := 5 * time.Second; hi > tc.full+slack || lo < tc.full/2 || hi-lo < tc.full/20 {
			t.Errorf("attempt %d of %d: delays from %v to %v, want spread over [%v, %v]", tc.attempt, tc.maxAttempts, lo, hi, tc.full/2, tc.full)
		}
	}
}
