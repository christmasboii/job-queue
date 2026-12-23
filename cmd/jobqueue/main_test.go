package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	neturl "net/url"
	"os"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/queue"
)

func TestSplitList(t *testing.T) {
	if got := splitList(" a, b ,,c"); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("got %q", got)
	}
	if got := splitList(""); got != nil {
		t.Errorf("got %q", got)
	}
}

func TestDemoHandlers(t *testing.T) {
	run := func(ctx context.Context, kind, payload string) error {
		return demoHandlers[kind](ctx, &queue.Job{JobRow: queue.JobRow{Payload: json.RawMessage(payload)}})
	}
	synctest.Test(t, func(t *testing.T) {
		if err := run(t.Context(), "noop", `{}`); err != nil {
			t.Error(err)
		}
		start := time.Now()
		if err := run(t.Context(), "sleep", `{"ms":250}`); err != nil || time.Since(start) != 250*time.Millisecond {
			t.Errorf("sleep: %v after %v", err, time.Since(start))
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := run(ctx, "sleep", `{"ms":60000}`); err == nil {
			t.Error("sleep ignored its context")
		}
		if err := run(t.Context(), "sleep", `[]`); err == nil {
			t.Error("bad payload should fail")
		}
		if err := run(t.Context(), "fail", `{"message":"boom"}`); err == nil || err.Error() != "boom" {
			t.Errorf("fail: %v", err)
		}
	})
}

func TestPrune(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var calls []time.Duration
		answers := []struct {
			n   int64
			err error
		}{{pruneBatch, nil}, {pruneBatch, nil}, {7, nil}, {0, errors.New("database is down")}, {0, nil}}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			prune(ctx, func(ctx context.Context, age time.Duration, limit int) (int64, error) {
				if age != 5*time.Minute || limit != pruneBatch {
					t.Errorf("called with %v %d", age, limit)
				}
				calls = append(calls, time.Since(start))
				if len(calls) > len(answers) { // a delete that hangs until it is cancelled
					<-ctx.Done()
					return 0, ctx.Err()
				}
				a := answers[len(calls)-1]
				return a.n, a.err
			}, 5*time.Minute)
		}()
		time.Sleep(100 * time.Second)
		cancel()
		<-done
		// Full batches follow each other at once, all else waits for the next round.
		s := time.Second
		if want := []time.Duration{0, 0, 0, 30 * s, 60 * s, 90 * s}; !slices.Equal(calls, want) {
			t.Errorf("called at %v, want %v", calls, want)
		}
		if took := time.Since(start); took != 100*s {
			t.Errorf("stopped %v after the shutdown began", took-100*s)
		}
	})
}

// The command itself, against a database: it prunes, and stops when told to.
func TestWorkerPrunes(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		if os.Getenv("CI") == "true" {
			t.Fatal("TEST_DATABASE_URL must be set in CI")
		}
		t.Skip("TEST_DATABASE_URL not set")
	}
	schema := fmt.Sprintf("jq_cmd_test_%d", time.Now().UnixNano())
	if err := db.ResetSchema(t.Context(), url, schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.DropSchema(context.Background(), url, schema); err != nil {
			t.Error(err)
		}
	})
	// The command takes only a URL, so the schema has to be in it.
	parsed, err := neturl.Parse(url)
	if err != nil {
		t.Fatal(err)
	}
	q := parsed.Query()
	q.Set("search_path", schema)
	parsed.RawQuery = q.Encode()
	t.Setenv("DATABASE_URL", parsed.String())
	if err := migrate(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(t.Context(), url, schema, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(t.Context(), `INSERT INTO jobs (queue, kind, payload, priority, state, max_attempts, allowance, run_at, finished_at)
		SELECT 'q', 'k', '{}', 0, s, 1, 1, now(), now() - age FROM unnest(ARRAY['completed', 'cancelled', 'dead']) s,
			unnest(ARRAY[interval '2 hours', interval '0']) age, generate_series(1, 1200)`); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- work(ctx, []string{"-prune-after", "1h", "-queues", "other"}) }()
	left := func() (n int) {
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM jobs`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for deadline := time.Now().Add(20 * time.Second); left() > 4800 && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
	}
	if n := left(); n != 4800 { // all the dead, and the 2400 that finished just now
		t.Errorf("%d jobs left, want 4800", n)
	}
	cancel()
	select {
	case err := <-stopped:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(10 * time.Second):
		t.Error("the worker did not stop")
	}
}

func TestWorkerRejectsNegativePruneAge(t *testing.T) {
	if err := work(t.Context(), []string{"-prune-after", "-1h"}); err == nil {
		t.Error("accepted")
	}
}

// A request in progress when shutdown starts must still get its answer.
func TestListenFinishesRequestsOnShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	started, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan error, 1)
	go func() {
		stopped <- listen(ctx, addr, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			close(started)
			<-release
			io.WriteString(w, "done")
		}))
	}()
	for {
		c, err := net.Dial("tcp", addr)
		if err == nil {
			c.Close()
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	answer := make(chan string, 1)
	go func() {
		res, err := http.Get("http://" + addr)
		if err != nil {
			answer <- err.Error()
			return
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		answer <- string(b)
	}()
	<-started
	cancel()
	select {
	case err := <-stopped:
		t.Fatalf("stopped with a request in progress: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if got := <-answer; got != "done" {
		t.Errorf("answer = %q", got)
	}
	if err := <-stopped; err != nil {
		t.Error(err)
	}
}
