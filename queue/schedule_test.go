package queue

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNextRun(t *testing.T) {
	t.Parallel()
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, tc := range []struct{ spec, prev, now, want string }{
		{"0 9 * * *", "2026-03-01T09:00:00Z", "2026-03-01T09:00:01Z", "2026-03-02T09:00:00Z"},
		{"0 9 * * *", "2026-03-01T09:00:00Z", "2026-03-05T12:00:00Z", "2026-03-06T09:00:00Z"},           // missed ticks collapse
		{"0 9 * * *", "2026-03-01T10:00:00+05:30", "2026-03-01T10:00:00+05:30", "2026-03-01T09:00:00Z"}, // UTC whatever the input
		{"@every 10s", "2026-03-01T09:00:00Z", "2026-03-01T09:00:03Z", "2026-03-01T09:00:10Z"},          // no drift
		{"@every 10s", "2026-03-01T09:00:00Z", "2026-03-01T09:05:03Z", "2026-03-01T09:05:13Z"},
	} {
		got, err := nextRun(tc.spec, at(tc.prev), at(tc.now))
		if err != nil || !got.Equal(at(tc.want)) {
			t.Errorf("%s after %s at %s: %v %v, want %s", tc.spec, tc.prev, tc.now, got, err, tc.want)
		}
	}
	for _, spec := range []string{"", "nonsense", "* * * *", "61 * * * *", "0 0 30 2 *", "TZ=UTC", "CRON_TZ=Asia/Tokyo 0 9 * * *"} {
		if _, err := nextRun(spec, time.Now(), time.Now()); !errors.Is(err, ErrInvalid) {
			t.Errorf("%q: %v, want ErrInvalid", spec, err)
		}
	}
}

func TestScheduleAdmin(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	s := Schedule{Name: "s", Cron: "@every 1h", Kind: "k"}
	first, err := c.UpsertSchedule(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	if first.Queue != DefaultQueue || first.MaxAttempts != DefaultMaxAttempts || time.Until(first.NextRunAt) < 50*time.Minute {
		t.Errorf("stored %+v", first)
	}
	exec(t, pool, `UPDATE schedules SET next_run_at = next_run_at - interval '30 minutes'`)
	s.Priority = 4
	same, err := c.UpsertSchedule(ctx, s)
	if err != nil || same.Priority != 4 || !same.NextRunAt.Equal(first.NextRunAt.Add(-30*time.Minute)) {
		t.Errorf("upsert with the same cron spec moved the tick: %+v %v", same, err)
	}
	s.Cron = "@every 2h"
	if moved, err := c.UpsertSchedule(ctx, s); err != nil || time.Until(moved.NextRunAt) < 110*time.Minute {
		t.Errorf("upsert with a new cron spec: %+v %v", moved, err)
	}
	for _, bad := range []Schedule{{Cron: "@every 1h", Kind: "k"}, {Name: "x", Cron: "bad", Kind: "k"}, {Name: "x", Cron: "@every 1h"}} {
		if _, err := c.UpsertSchedule(ctx, bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("%+v: %v", bad, err)
		}
	}
	if list, err := c.ListSchedules(ctx); err != nil || len(list) != 1 || list[0].Name != "s" {
		t.Errorf("list: %+v %v", list, err)
	}
	if err := c.DeleteSchedule(ctx, "s"); err != nil {
		t.Error(err)
	}
	if err := c.DeleteSchedule(ctx, "s"); !errors.Is(err, ErrNotFound) {
		t.Errorf("second delete: %v", err)
	}
}

func TestSchedulesFireOnce(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c, ctx := NewClient(pool), t.Context()
	const schedules = 20
	for i := range schedules {
		// Down for three hours: three missed ticks make one job.
		_, err := c.UpsertSchedule(ctx, Schedule{Name: strings.Repeat("s", i+1), Cron: "@every 1h", Kind: "k",
			NextRunAt: time.Now().Add(-3*time.Hour - time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
	}
	// Written past the API's validation, and first in line.
	exec(t, pool, `INSERT INTO schedules (name, cron, queue, kind, payload, priority, max_attempts, next_run_at) VALUES
		('bad cron', 'nonsense', 'default', 'k', '{}', 0, 5, now() - interval '1 day'),
		('bad job', '@every 1h', 'default', '', '{}', 0, 5, now() - interval '1 day')`)

	var ran, badSchedule atomic.Int32
	for range 4 {
		cfg := testConfig(t)
		cfg.OnError = func(err error) {
			if strings.Contains(err.Error(), `schedule "bad`) {
				badSchedule.Add(1)
			} else {
				t.Error(err)
			}
		}
		startWorker(t, pool, cfg, map[string]Handler{"k": func(context.Context, *Job) error { ran.Add(1); return nil }})
	}
	eventually(t, "every schedule has advanced", func() bool {
		return count(t, pool, `SELECT count(*) FROM schedules WHERE next_run_at <= now()`) == 0
	})
	eventually(t, "the jobs are done", func() bool {
		return count(t, pool, `SELECT count(*) FROM jobs WHERE state <> 'completed'`) == 0
	})
	if n := count(t, pool, `SELECT count(*) FROM jobs`); n != schedules || ran.Load() != schedules {
		t.Errorf("%d jobs, %d runs, want %d", n, ran.Load(), schedules)
	}
	if n := badSchedule.Load(); n != 2 {
		t.Errorf("bad schedules were reported %d times, want once each", n)
	}
}

func TestScheduleRepeats(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	c := NewClient(pool)
	if _, err := c.UpsertSchedule(t.Context(), Schedule{Name: "s", Cron: "@every 1s", Kind: "k"}); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		startWorker(t, pool, testConfig(t), map[string]Handler{"k": func(context.Context, *Job) error { return nil }})
	}
	eventually(t, "three ticks have fired", func() bool { return count(t, pool, `SELECT count(*) FROM jobs`) >= 3 })
	if n := count(t, pool, `SELECT count(*) FROM (SELECT date_trunc('second', run_at) FROM jobs GROUP BY 1 HAVING count(*) > 1) d`); n != 0 {
		t.Errorf("%d ticks fired twice", n)
	}
}
