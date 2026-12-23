package queue

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/robfig/cron/v3"
)

const scheduleColumns = `name, cron, queue, kind, payload, priority, max_attempts, next_run_at`

func (s *Schedule) fields() []any {
	return []any{&s.Name, &s.Cron, &s.Queue, &s.Kind, &s.Payload, &s.Priority, &s.MaxAttempts, &s.NextRunAt}
}

func scanSchedule(row pgx.CollectableRow) (Schedule, error) {
	var s Schedule
	err := row.Scan(s.fields()...)
	return s, err
}

func (s *Schedule) params() EnqueueParams {
	return EnqueueParams{Queue: s.Queue, Kind: s.Kind, Payload: s.Payload, Priority: s.Priority, MaxAttempts: s.MaxAttempts}
}

// nextRun returns the first tick after both prev and now. Counting from prev
// keeps @every from drifting, and passing over ticks before now collapses
// missed ones into the run being enqueued.
func nextRun(spec string, prev, now time.Time) (time.Time, error) {
	// The parser would accept a time zone, and panics on a malformed one.
	if strings.HasPrefix(spec, "TZ=") || strings.HasPrefix(spec, "CRON_TZ=") {
		return time.Time{}, fmt.Errorf("%w: cron spec is always UTC and takes no time zone", ErrInvalid)
	}
	sched, err := cron.ParseStandard(spec)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: cron spec: %v", ErrInvalid, err)
	}
	next := sched.Next(prev.UTC())
	if !next.After(now) {
		next = sched.Next(now.UTC())
	}
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("%w: cron spec %q never fires", ErrInvalid, spec)
	}
	return next, nil
}

// UpsertSchedule creates or replaces the schedule with s.Name. A non-zero
// NextRunAt sets the next tick. Otherwise it is computed, except that a
// schedule whose cron spec is unchanged keeps the tick it has, so upserting at
// every deploy does not postpone it.
func (c *Client) UpsertSchedule(ctx context.Context, s Schedule) (Schedule, error) {
	if s.Name == "" {
		return Schedule{}, fmt.Errorf("%w: schedule name is required", ErrInvalid)
	}
	if err := validText("schedule name", s.Name); err != nil {
		return Schedule{}, err
	}
	ps, err := normalize([]EnqueueParams{s.params()})
	if err != nil {
		return Schedule{}, err
	}
	p := ps[0]
	var now time.Time
	if err := c.pool.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
		return Schedule{}, fmt.Errorf("queue: upsert schedule: %w", err)
	}
	next, err := nextRun(s.Cron, now, now)
	if err != nil {
		return Schedule{}, err
	}
	explicit := !s.NextRunAt.IsZero()
	if explicit {
		next = s.NextRunAt
	}
	rows, err := c.pool.Query(ctx, `
		INSERT INTO schedules AS s (`+scheduleColumns+`)
		VALUES ($1, $2, $3, $4, $5::text::jsonb, $6, $7, $8)
		ON CONFLICT (name) DO UPDATE SET
			cron = EXCLUDED.cron, queue = EXCLUDED.queue, kind = EXCLUDED.kind, payload = EXCLUDED.payload,
			priority = EXCLUDED.priority, max_attempts = EXCLUDED.max_attempts,
			next_run_at = CASE WHEN s.cron = EXCLUDED.cron AND NOT $9 THEN s.next_run_at ELSE EXCLUDED.next_run_at END
		RETURNING `+scheduleColumns,
		s.Name, s.Cron, p.Queue, p.Kind, string(p.Payload), p.Priority, p.MaxAttempts, next, explicit)
	if err != nil {
		return Schedule{}, enqueueError(err)
	}
	out, err := pgx.CollectExactlyOneRow(rows, scanSchedule)
	if err != nil {
		return Schedule{}, enqueueError(err)
	}
	return out, nil
}

// DeleteSchedule removes a schedule, or returns ErrNotFound. Jobs it has
// already enqueued stay.
func (c *Client) DeleteSchedule(ctx context.Context, name string) error {
	if name == "" {
		return fmt.Errorf("%w: schedule name is required", ErrInvalid)
	}
	if err := validText("schedule name", name); err != nil {
		return err
	}
	tag, err := c.pool.Exec(ctx, `DELETE FROM schedules WHERE name = $1`, name)
	if err != nil {
		return fmt.Errorf("queue: delete schedule: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: schedule %q", ErrNotFound, name)
	}
	return nil
}

// ListSchedules returns all schedules by name.
func (c *Client) ListSchedules(ctx context.Context) ([]Schedule, error) {
	rows, err := c.pool.Query(ctx, `SELECT `+scheduleColumns+` FROM schedules ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("queue: list schedules: %w", err)
	}
	list, err := pgx.CollectRows(rows, scanSchedule)
	if err != nil {
		return nil, fmt.Errorf("queue: list schedules: %w", err)
	}
	return list, nil
}

// badScheduleDelay is how long a schedule that cannot be enqueued is set aside.
const badScheduleDelay = time.Minute

func (w *Worker) scheduleLoop(ctx context.Context) {
	w.every(ctx, min(w.cfg.PollInterval, time.Second), func() error {
		for {
			fired, err := w.fireNext(ctx)
			if err != nil {
				return fmt.Errorf("queue: scheduler: %w", err)
			}
			if !fired {
				return nil
			}
		}
	})
}

// fireNext enqueues one due schedule's job and advances the schedule, in one
// transaction, and reports whether there was one.
func (w *Worker) fireNext(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, w.statementTimeout())
	defer cancel()
	var fired bool
	err := pgx.BeginFunc(ctx, w.db, func(tx pgx.Tx) error {
		var s Schedule
		var now time.Time
		err := tx.QueryRow(ctx, `SELECT now(), `+scheduleColumns+` FROM schedules
			WHERE next_run_at <= now() ORDER BY next_run_at LIMIT 1 FOR UPDATE SKIP LOCKED`).
			Scan(append([]any{&now}, s.fields()...)...)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		fired = true
		next, err := nextRun(s.Cron, s.NextRunAt, now)
		if err == nil {
			// In a savepoint, so that a refused insert leaves tx usable.
			err = pgx.BeginFunc(ctx, tx, func(tx pgx.Tx) error {
				_, err := enqueueTx(ctx, tx, s.params())
				return err
			})
		}
		if err != nil {
			w.cfg.OnError(fmt.Errorf("queue: schedule %q: %w", s.Name, err))
			next = now.Add(badScheduleDelay)
		}
		_, err = tx.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE name = $1`, s.Name, next)
		return err
	})
	return fired, err
}
