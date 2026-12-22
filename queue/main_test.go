package queue

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newPool returns a pool on a fresh, migrated schema that is dropped after the test.
func newPool(t *testing.T, configure ...func(*pgxpool.Config)) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		if os.Getenv("CI") == "true" {
			t.Fatal("TEST_DATABASE_URL must be set in CI")
		}
		t.Skip("set TEST_DATABASE_URL to run the tests that need Postgres")
	}
	ctx := context.Background()
	schema := fmt.Sprintf("test_%016x", rand.Uint64())
	admin := func(sql string) {
		conn, err := pgx.Connect(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Error(err)
		}
	}
	admin("CREATE SCHEMA " + schema)
	t.Cleanup(func() { admin("DROP SCHEMA " + schema + " CASCADE") })

	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 4
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.ConnConfig.RuntimeParams["application_name"] = schema
	for _, f := range configure {
		f(cfg)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return pool
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func count(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) (n int) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func mustEnqueue(t *testing.T, c *Client, p EnqueueParams) JobRow {
	t.Helper()
	res, err := c.Enqueue(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	return res.Job
}

func mustGet(t *testing.T, c *Client, id int64) JobRow {
	t.Helper()
	j, err := c.Get(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitState(t *testing.T, c *Client, id int64, s State) (j JobRow) {
	t.Helper()
	eventually(t, fmt.Sprintf("job %d is %s", id, s), func() bool {
		j = mustGet(t, c, id)
		return j.State == s
	})
	return j
}

func receive[T any](t *testing.T, ch <-chan T, what string) (v T) {
	t.Helper()
	select {
	case v = <-ch:
	case <-time.After(20 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
	return v
}

// recorder is a Metrics that counts.
type recorder struct {
	mu                 sync.Mutex
	outcomes           map[string]int
	claimed            int
	reaped, reapedDead int
}

func (r *recorder) JobFinished(_, _, outcome string, _ time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.outcomes == nil {
		r.outcomes = map[string]int{}
	}
	r.outcomes[outcome]++
}

func (r *recorder) JobClaimed(_, _ string, _ time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.claimed++
}

func (r *recorder) JobsReaped(available, dead int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reaped += available
	r.reapedDead += dead
}

func (r *recorder) outcome(o string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.outcomes[o]
}

// testConfig is a worker that retries and polls quickly.
func testConfig(t *testing.T) WorkerConfig {
	return WorkerConfig{
		PollInterval: 20 * time.Millisecond,
		ReapInterval: 50 * time.Millisecond,
		BackoffBase:  time.Millisecond,
		BackoffMax:   20 * time.Millisecond,
		OnError:      func(err error) { t.Log("worker:", err) },
	}
}

// startWorker runs a worker until stop, which waits for Run to return. The end
// of the test stops it too.
func startWorker(t *testing.T, pool *pgxpool.Pool, cfg WorkerConfig, handlers map[string]Handler) (stop func()) {
	t.Helper()
	w := NewWorker(pool, cfg)
	for kind, h := range handlers {
		w.Handle(kind, h)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	t.Cleanup(stop)
	return stop
}

// newEngine returns a worker whose loops are not running, to call its
// statements one at a time.
func newEngine(t *testing.T, pool *pgxpool.Pool, cfg WorkerConfig, kinds ...string) *Worker {
	t.Helper()
	w := NewWorker(pool, cfg)
	w.kinds = kinds
	var err error
	if w.db, err = w.connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.db.Close)
	return w
}

func claimOne(t *testing.T, w *Worker) *Job {
	t.Helper()
	rows, err := w.claim(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("claimed %d jobs, want 1", len(rows))
	}
	return &Job{JobRow: rows[0]}
}
