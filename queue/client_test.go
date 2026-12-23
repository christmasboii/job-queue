package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMigrateConcurrently(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	exec(t, pool, `DROP TABLE jobs, schedules, job_queue_migrations`)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := Migrate(t.Context(), pool); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	mustEnqueue(t, NewClient(pool), EnqueueParams{Kind: "k"})
}

func TestEnqueueDefaultsAndRoundTrip(t *testing.T) {
	t.Parallel()
	c := NewClient(newPool(t))
	j := mustEnqueue(t, c, EnqueueParams{Kind: "k"})
	if j.Queue != DefaultQueue || j.MaxAttempts != DefaultMaxAttempts || string(j.Payload) != "{}" ||
		j.State != StateAvailable || j.Attempt != 0 || time.Since(j.RunAt).Abs() > time.Minute {
		t.Errorf("unexpected defaults: %+v", j)
	}
	at := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	j = mustEnqueue(t, c, EnqueueParams{Queue: "q", Kind: "k", Payload: json.RawMessage(`{"s": "a\\u0000é"}`),
		Priority: -3, RunAt: at, MaxAttempts: 7, IdempotencyKey: "key"})
	got := mustGet(t, c, j.ID)
	if got.Queue != "q" || string(got.Payload) != `{"s": "a\\u0000é"}` || got.Priority != -3 ||
		!got.RunAt.Equal(at) || got.MaxAttempts != 7 || *got.IdempotencyKey != "key" {
		t.Errorf("stored %+v", got)
	}
}

func TestInvalidInput(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	long := strings.Repeat("x", 300)
	for name, p := range map[string]EnqueueParams{
		"no kind":          {},
		"long kind":        {Kind: long},
		"long key":         {Kind: "k", IdempotencyKey: long},
		"NUL in queue":     {Kind: "k", Queue: "a\x00"},
		"bad UTF-8":        {Kind: "k\xff"},
		"negative max":     {Kind: "k", MaxAttempts: -1},
		"huge max":         {Kind: "k", MaxAttempts: 1 << 31},
		"bad JSON":         {Kind: "k", Payload: json.RawMessage(`{`)},
		"bad UTF-8 JSON":   {Kind: "k", Payload: json.RawMessage("\"\xff\"")},
		"escaped NUL":      {Kind: "k", Payload: json.RawMessage(`"\\\u0000"`)},
		"lone surrogate":   {Kind: "k", Payload: json.RawMessage(`"\ud800"`)},
		"oversized number": {Kind: "k", Payload: json.RawMessage(`1e999999`)},
	} {
		if _, err := c.Enqueue(ctx, p); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
	_, getErr := c.Get(ctx, 0)
	_, retryErr := c.Retry(ctx, -1)
	_, cancelErr := c.Cancel(ctx, 0)
	_, stateErr := c.List(ctx, ListFilter{State: "bogus"})
	_, limitErr := c.List(ctx, ListFilter{Limit: -1})
	_, ageErr := c.Prune(ctx, -time.Second, 1)
	_, pruneErr := c.Prune(ctx, 0, 0)
	_, retryDeadErr := c.RetryDead(ctx, RetryFilter{}, 0)
	_, retryKindErr := c.RetryDead(ctx, RetryFilter{Kind: "a\x00"}, 1)
	_, bucketErr := c.Throughput(ctx, 1500*time.Millisecond, 1)
	_, bucketsErr := c.Throughput(ctx, time.Second, 0)
	for i, err := range []error{getErr, retryErr, cancelErr, stateErr, limitErr, ageErr, pruneErr,
		retryDeadErr, retryKindErr, bucketErr, bucketsErr,
		c.DeleteSchedule(ctx, ""), NewWorker(pool, WorkerConfig{}).Run(ctx)} {
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("call %d: got %v, want ErrInvalid", i, err)
		}
	}
	if _, err := c.EnqueueBatch(ctx, []EnqueueParams{{Kind: "k"}, {}}); !errors.Is(err, ErrInvalid) {
		t.Errorf("batch: %v", err)
	}
	if n := count(t, pool, `SELECT count(*) FROM jobs`); n != 0 {
		t.Errorf("%d jobs stored from invalid input", n)
	}
	if _, err := c.Get(ctx, 999); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get of a missing job: %v", err)
	}
}

func TestIdempotentEnqueueConcurrently(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	var mu sync.Mutex
	ids, created := map[int64]bool{}, 0
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			res, err := c.Enqueue(t.Context(), EnqueueParams{Kind: fmt.Sprint("k", i), IdempotencyKey: "same"})
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			ids[res.Job.ID] = true
			if !res.Duplicate {
				created++
			}
		})
	}
	wg.Wait()
	if len(ids) != 1 || created != 1 || count(t, pool, `SELECT count(*) FROM jobs`) != 1 {
		t.Errorf("ids %v, created %d; want one job", ids, created)
	}
	if other := mustEnqueue(t, c, EnqueueParams{Queue: "other", Kind: "k", IdempotencyKey: "same"}); ids[other.ID] {
		t.Error("key is not scoped to its queue")
	}
}

func TestEnqueueTx(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	for _, commit := range []bool{false, true} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		res, err := c.EnqueueTx(ctx, tx, EnqueueParams{Kind: "k"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Get(ctx, res.Job.ID); !errors.Is(err, ErrNotFound) {
			t.Errorf("job visible before commit: %v", err)
		}
		if commit {
			err = tx.Commit(ctx)
		} else {
			err = tx.Rollback(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Get(ctx, res.Job.ID); (err == nil) != commit {
			t.Errorf("commit=%v: Get returned %v", commit, err)
		}
	}
}

func TestEnqueueBatch(t *testing.T) {
	t.Parallel()
	c := NewClient(newPool(t))
	old := mustEnqueue(t, c, EnqueueParams{Kind: "old", IdempotencyKey: "m"})
	res, err := c.EnqueueBatch(t.Context(), []EnqueueParams{
		{Kind: "0", IdempotencyKey: "z"}, {Kind: "1"}, {Kind: "2", IdempotencyKey: "m"},
		{Kind: "3", IdempotencyKey: "a"}, {Kind: "4", IdempotencyKey: "z"}, {Kind: "5"},
	})
	if err != nil {
		t.Fatal(err)
	}
	wantKind := []string{"0", "1", "old", "3", "0", "5"}
	wantDup := []bool{false, false, true, false, true, false}
	last := int64(0)
	for i, r := range res {
		if r.Job.Kind != wantKind[i] || r.Duplicate != wantDup[i] {
			t.Errorf("result %d: kind %s duplicate %v", i, r.Job.Kind, r.Duplicate)
		}
		if !r.Duplicate {
			if r.Job.ID <= last {
				t.Errorf("ids do not follow input order at %d", i)
			}
			last = r.Job.ID
		}
	}
	if res[2].Job.ID != old.ID || res[4].Job.ID != res[0].Job.ID {
		t.Error("duplicates do not point at the existing job")
	}
	if res, err := c.EnqueueBatch(t.Context(), nil); err != nil || len(res) != 0 {
		t.Errorf("empty batch: %v %v", res, err)
	}
}

func TestOverlappingBatchesDoNotDeadlock(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	const keys = 2000
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for round := range 5 {
				ps := make([]EnqueueParams, keys)
				for i := range ps {
					k := i // odd callers go through the keys backwards
					if g%2 == 1 {
						k = keys - 1 - i
					}
					ps[i] = EnqueueParams{Kind: "k", IdempotencyKey: fmt.Sprintf("%d-%d", round, k)}
				}
				res, err := c.EnqueueBatch(t.Context(), ps)
				if err != nil {
					t.Error(err)
					return
				}
				for i := range res {
					if *res[i].Job.IdempotencyKey != ps[i].IdempotencyKey {
						t.Errorf("result %d is for another key", i)
						return
					}
				}
			}
		})
	}
	wg.Wait()
	if n := count(t, pool, `SELECT count(*) FROM jobs`); n != 5*keys {
		t.Errorf("%d jobs, want %d", n, 5*keys)
	}
}

func TestRetryAndCancelRules(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	for _, s := range allStates {
		id := mustEnqueue(t, c, EnqueueParams{Kind: "k", MaxAttempts: 3}).ID
		set := func() {
			exec(t, pool, `UPDATE jobs SET state = $2, attempt = 3, max_attempts = 3,
				lease_expires_at = CASE WHEN $2 = 'running' THEN now() + interval '1 hour' END WHERE id = $1`, id, string(s))
		}
		set()
		got, err := c.Cancel(ctx, id)
		if s == StateAvailable {
			if err != nil || got.State != StateCancelled || got.FinishedAt == nil {
				t.Errorf("cancel %s: %+v %v", s, got, err)
			}
		} else if !errors.Is(err, ErrInvalidState) || mustGet(t, c, id).State != s {
			t.Errorf("cancel %s: %v", s, err)
		}
		set()
		got, err = c.Retry(ctx, id)
		if s == StateDead || s == StateCancelled {
			if err != nil || got.State != StateAvailable || got.Attempt != 3 || got.MaxAttempts != 6 || got.FinishedAt != nil {
				t.Errorf("retry %s: %+v %v", s, got, err)
			}
		} else if !errors.Is(err, ErrInvalidState) || mustGet(t, c, id).State != s {
			t.Errorf("retry %s: %v", s, err)
		}
	}
	if _, err := c.Cancel(ctx, 999); !errors.Is(err, ErrNotFound) {
		t.Errorf("cancel of a missing job: %v", err)
	}
	if _, err := c.Retry(ctx, 999); !errors.Is(err, ErrNotFound) {
		t.Errorf("retry of a missing job: %v", err)
	}
}

func TestListAndStats(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	a := mustEnqueue(t, c, EnqueueParams{Queue: "a", Kind: "k", RunAt: time.Now().Add(-time.Minute)})
	b := mustEnqueue(t, c, EnqueueParams{Queue: "a", Kind: "k", RunAt: time.Now().Add(time.Hour)})
	d := mustEnqueue(t, c, EnqueueParams{Queue: "b", Kind: "k"})
	exec(t, pool, `UPDATE jobs SET state = 'dead' WHERE id = $1`, d.ID)

	for _, tc := range []struct {
		f    ListFilter
		want []int64
	}{
		{ListFilter{}, []int64{d.ID, b.ID, a.ID}},
		{ListFilter{Limit: 1}, []int64{d.ID}},
		{ListFilter{BeforeID: b.ID}, []int64{a.ID}},
		{ListFilter{Queue: "a"}, []int64{b.ID, a.ID}},
		{ListFilter{Queue: "a", State: StateAvailable, BeforeID: b.ID, Limit: 5}, []int64{a.ID}},
		{ListFilter{State: StateDead}, []int64{d.ID}},
	} {
		jobs, err := c.List(ctx, tc.f)
		if err != nil {
			t.Fatal(err)
		}
		ids := []int64{}
		for _, j := range jobs {
			ids = append(ids, j.ID)
		}
		if fmt.Sprint(ids) != fmt.Sprint(tc.want) {
			t.Errorf("List(%+v) = %v, want %v", tc.f, ids, tc.want)
		}
	}

	stats, err := c.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(stats) != 2 || stats[0].Queue != "a" || stats[0].Counts[StateAvailable] != 2 || stats[0].Scheduled != 1 ||
		stats[0].OldestDueSeconds < 59 || stats[0].OldestDueSeconds > 120 ||
		stats[1].Counts[StateDead] != 1 || stats[1].OldestDueSeconds != 0 {
		t.Errorf("stats %+v", stats)
	}
}

// kill makes n dead jobs that used up three attempts, the first of them longest ago.
func kill(t *testing.T, pool *pgxpool.Pool, queue, kind string, n int) {
	t.Helper()
	exec(t, pool, `INSERT INTO jobs (queue, kind, payload, priority, state, attempt, max_attempts, allowance, run_at, finished_at)
		SELECT $1, $2, '{}', 0, 'dead', 3, 3, 3, now(), now() - ($3 - i) * interval '1 second' FROM generate_series(1, $3::int) i`, queue, kind, n)
}

func TestRetryDead(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	kill(t, pool, "a", "x", 3)
	kill(t, pool, "a", "y", 2)
	kill(t, pool, "b", "x", 2)
	cancelled := mustEnqueue(t, c, EnqueueParams{Queue: "a", Kind: "x"})
	if _, err := c.Cancel(ctx, cancelled.ID); err != nil {
		t.Fatal(err)
	}
	retry := func(f RetryFilter, limit int, want int64) {
		t.Helper()
		if n, err := c.RetryDead(ctx, f, limit); err != nil || n != want {
			t.Errorf("RetryDead(%+v, %d) = %d %v, want %d", f, limit, n, err, want)
		}
	}
	retry(RetryFilter{Queue: "none"}, 10, 0)
	retry(RetryFilter{Queue: "a", Kind: "x"}, 2, 2)
	// The ones that died first, with what Retry would have done to them.
	for id := int64(1); id <= 3; id++ {
		j := mustGet(t, c, id)
		if id == 3 {
			if j.State != StateDead {
				t.Errorf("job 3 is %s, beyond the limit", j.State)
			}
		} else if j.State != StateAvailable || j.Attempt != 3 || j.MaxAttempts != 6 || j.FinishedAt != nil || time.Since(j.RunAt).Abs() > time.Minute {
			t.Errorf("retried job %+v", j)
		}
	}
	// Job 1 dies again at once. The others must still get their turn before it.
	exec(t, pool, `UPDATE jobs SET state = 'dead', finished_at = now() WHERE id = 1`)
	retry(RetryFilter{Queue: "a", Kind: "x"}, 1, 1)
	if s := mustGet(t, c, 3).State; s != StateAvailable {
		t.Errorf("job 3 is %s: a job that keeps dying went before it", s)
	}
	retry(RetryFilter{Kind: "x"}, 100, 3)
	retry(RetryFilter{}, 100, 2)
	retry(RetryFilter{}, 100, 0)
	if s := mustGet(t, c, cancelled.ID).State; s != StateCancelled {
		t.Errorf("cancelled job became %s", s)
	}
}

func TestRetryDeadSkipsLockedJobs(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	kill(t, pool, "a", "x", 2)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err := tx.Exec(ctx, `SELECT FROM jobs WHERE id = 1 FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if n, err := c.RetryDead(short, RetryFilter{}, 10); err != nil || n != 1 {
		t.Errorf("retried %d (%v), want the one job that is not locked", n, err)
	}
}

// Several people press the button while workers run what comes back.
func TestRetryDeadConcurrently(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	const jobs = 3000
	kill(t, pool, DefaultQueue, "x", jobs)
	var runs atomic.Int64
	cfg := testConfig(t)
	cfg.Concurrency = 20
	startWorker(t, pool, cfg, map[string]Handler{"x": func(context.Context, *Job) error {
		runs.Add(1)
		return nil
	}})
	var retried atomic.Int64
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			// Until none are left, and not until a call finds none: it finds
			// none too when the others hold all of them.
			for count(t, pool, `SELECT count(*) FROM jobs WHERE state = 'dead'`) > 0 {
				n, err := c.RetryDead(t.Context(), RetryFilter{}, 100)
				if err != nil {
					t.Error(err)
					return
				}
				retried.Add(n)
			}
		})
	}
	wg.Wait()
	eventually(t, "every job is completed", func() bool {
		return count(t, pool, `SELECT count(*) FROM jobs WHERE state = 'completed' AND attempt = 4`) == jobs
	})
	if retried.Load() != jobs || runs.Load() != jobs {
		t.Errorf("retried %d, ran %d, want %d of each", retried.Load(), runs.Load(), jobs)
	}
}

func TestRetryDeadWakesWorkers(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	cfg := testConfig(t)
	cfg.PollInterval = time.Hour
	startWorker(t, pool, cfg, map[string]Handler{"x": func(context.Context, *Job) error { return nil }})
	eventually(t, "the worker listens", func() bool {
		return count(t, pool, `SELECT count(*) FROM pg_stat_activity
			WHERE application_name = current_setting('application_name') AND query LIKE 'LISTEN%'`) == 1
	})
	for i := range 5 {
		kill(t, pool, DefaultQueue, "x", 1)
		if n, err := c.RetryDead(t.Context(), RetryFilter{}, 10); err != nil || n != 1 {
			t.Fatalf("retried %d %v", n, err)
		}
		waitState(t, c, int64(i+1), StateCompleted)
	}
}

func TestListOmitsPayload(t *testing.T) {
	t.Parallel()
	c := NewClient(newPool(t))
	want := mustEnqueue(t, c, EnqueueParams{Kind: "k", Payload: json.RawMessage(`{"a": 1}`)})
	jobs, err := c.List(t.Context(), ListFilter{OmitPayload: true})
	if err != nil || len(jobs) != 1 || jobs[0].ID != want.ID || jobs[0].Kind != "k" || jobs[0].Payload != nil {
		t.Errorf("got %+v %v", jobs, err)
	}
}

func TestLiveStatsAgreesWithStats(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	for i, s := range allStates {
		for range i + 1 {
			id := mustEnqueue(t, c, EnqueueParams{Queue: "a", Kind: "k", RunAt: time.Now().Add(-time.Minute)}).ID
			exec(t, pool, `UPDATE jobs SET state = $2, lease_expires_at = CASE WHEN $2 = 'running' THEN now() END WHERE id = $1`, id, string(s))
		}
	}
	mustEnqueue(t, c, EnqueueParams{Queue: "a", Kind: "k", RunAt: time.Now().Add(time.Hour)})
	mustEnqueue(t, c, EnqueueParams{Queue: "b", Kind: "k"})
	done := mustEnqueue(t, c, EnqueueParams{Queue: "finished", Kind: "k"})
	exec(t, pool, `UPDATE jobs SET state = 'completed' WHERE id = $1`, done.ID)

	all, err := c.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	live, err := c.LiveStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 || len(live) != 2 {
		t.Fatalf("stats %+v, live %+v", all, live)
	}
	for i, l := range live {
		s := all[i]
		if l.Queue != s.Queue || l.Scheduled != s.Scheduled || l.OldestDueSeconds < s.OldestDueSeconds || l.OldestDueSeconds > s.OldestDueSeconds+30 {
			t.Errorf("live %+v, want %+v", l, s)
		}
		for _, state := range allStates {
			n, has := l.Counts[state]
			if finished := state == StateCompleted || state == StateCancelled; has == finished || !finished && n != s.Counts[state] {
				t.Errorf("queue %s %s: live %d (present %v), want %d", l.Queue, state, n, has, s.Counts[state])
			}
		}
	}
}

func TestThroughput(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	empty, err := c.Throughput(ctx, 10*time.Second, 3)
	if err != nil || len(empty.Completed) != 3 || empty.Completed[0]+empty.Completed[1]+empty.Completed[2] != 0 {
		t.Fatalf("empty table: %+v %v", empty, err)
	}
	// Buckets of a day, so that none can end while the test runs, except at midnight.
	const day = 24 * time.Hour
	var today time.Time
	if err := pool.QueryRow(ctx, `SELECT date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'`).Scan(&today); err != nil {
		t.Fatal(err)
	}
	for _, j := range []struct {
		at    time.Time
		state State
	}{
		{today, StateCompleted}, // still going on: left out
		{today.Add(-time.Microsecond), StateCompleted},
		{today.Add(-day), StateCompleted},
		{today.Add(-day), StateCancelled},
		{today.Add(-2*day - time.Microsecond), StateCompleted},
		{today.Add(-3 * day), StateCompleted},
		{today.Add(-3*day - time.Microsecond), StateCompleted}, // before the first
	} {
		id := mustEnqueue(t, c, EnqueueParams{Kind: "k"}).ID
		exec(t, pool, `UPDATE jobs SET state = $2, finished_at = $3 WHERE id = $1`, id, string(j.state), j.at)
	}
	got, err := c.Throughput(ctx, day, 3)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Start.Equal(today.Add(-3*day)) || got.Bucket != day || !slices.Equal(got.Completed, []int64{2, 0, 2}) {
		t.Errorf("got %+v, want 2 0 2 from %s", got, today.Add(-3*day))
	}
}

func TestPruneKeepsDeadAndUnfinished(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	for _, s := range allStates {
		for _, age := range []string{"2 hours", "0"} {
			id := mustEnqueue(t, c, EnqueueParams{Kind: "k"}).ID
			exec(t, pool, `UPDATE jobs SET state = $2, finished_at = now() - $3::text::interval,
				lease_expires_at = CASE WHEN $2 = 'running' THEN now() END WHERE id = $1`, id, string(s), age)
		}
	}
	for i, want := range []int64{1, 1, 0} {
		if n, err := c.Prune(ctx, time.Hour, 1); err != nil || n != want {
			t.Errorf("prune %d: %d %v, want %d", i, n, err, want)
		}
	}
	if n := count(t, pool, `SELECT count(*) FROM jobs WHERE state = 'dead'`); n != 2 {
		t.Errorf("%d dead jobs left, want 2", n)
	}
	if n := count(t, pool, `SELECT count(*) FROM jobs`); n != 8 {
		t.Errorf("%d jobs left, want 8", n)
	}
}
