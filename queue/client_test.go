package queue

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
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
	for i, err := range []error{getErr, retryErr, cancelErr, stateErr, limitErr, ageErr, pruneErr,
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
