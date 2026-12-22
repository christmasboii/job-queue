package queue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Client enqueues and administers jobs. It is safe for concurrent use.
type Client struct {
	pool     *pgxpool.Pool
	notifier notifier
}

// NewClient returns a client on pool, whose search_path selects the schema.
func NewClient(pool *pgxpool.Pool) *Client {
	return &Client{pool: pool, notifier: notifier{pool: pool}}
}

// jobColumns are the columns of JobRow, in the order of fields.
const jobColumns = `j.id, j.queue, j.kind, j.payload, j.priority, j.state, j.attempt, j.max_attempts,
	j.run_at, j.idempotency_key, j.worker_id, j.lease_expires_at, j.last_error, j.created_at, j.started_at, j.finished_at`

func (j *JobRow) fields() []any {
	return []any{&j.ID, &j.Queue, &j.Kind, &j.Payload, &j.Priority, &j.State, &j.Attempt, &j.MaxAttempts,
		&j.RunAt, &j.IdempotencyKey, &j.WorkerID, &j.LeaseExpiresAt, &j.LastError, &j.CreatedAt, &j.StartedAt, &j.FinishedAt}
}

func scanJob(row pgx.CollectableRow) (JobRow, error) {
	var j JobRow
	err := row.Scan(j.fields()...)
	return j, err
}

func (c *Client) one(ctx context.Context, sql string, args ...any) (JobRow, error) {
	rows, err := c.pool.Query(ctx, sql, args...)
	if err != nil {
		return JobRow{}, err
	}
	return pgx.CollectExactlyOneRow(rows, scanJob)
}

// Get returns one job, or ErrNotFound.
func (c *Client) Get(ctx context.Context, id int64) (JobRow, error) {
	if id <= 0 {
		return JobRow{}, fmt.Errorf("%w: job id must be positive", ErrInvalid)
	}
	job, err := c.one(ctx, `SELECT `+jobColumns+` FROM jobs j WHERE j.id = $1`, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return JobRow{}, ErrNotFound
	}
	if err != nil {
		return JobRow{}, fmt.Errorf("queue: get: %w", err)
	}
	return job, nil
}

// ListFilter selects jobs for List. Zero values mean no restriction.
type ListFilter struct {
	Queue    string
	State    State
	BeforeID int64 // only ids below this: pass the last id of a page to get the next
	Limit    int   // default 100, at most 1000
}

// List returns jobs newest first.
func (c *Client) List(ctx context.Context, f ListFilter) ([]JobRow, error) {
	if f.State != "" && !slices.Contains(allStates, f.State) {
		return nil, fmt.Errorf("%w: unknown state %q", ErrInvalid, f.State)
	}
	if f.BeforeID < 0 || f.Limit < 0 {
		return nil, fmt.Errorf("%w: before id and limit must not be negative", ErrInvalid)
	}
	if err := validText("queue", f.Queue); err != nil {
		return nil, err
	}
	if f.Limit == 0 {
		f.Limit = 100
	}
	// Only the conditions in use are sent, so the planner can use an index for them.
	sql, args := `SELECT `+jobColumns+` FROM jobs j WHERE true`, []any{}
	where := func(cond string, arg any) {
		args = append(args, arg)
		sql += fmt.Sprintf(" AND %s $%d", cond, len(args))
	}
	if f.Queue != "" {
		where("j.queue =", f.Queue)
	}
	if f.State != "" {
		// A literal, because a partial index cannot match a parameter. It is
		// one of allStates, so safe to splice.
		sql += ` AND j.state = '` + string(f.State) + `'`
	}
	if f.BeforeID > 0 {
		where("j.id <", f.BeforeID)
	}
	args = append(args, min(f.Limit, 1000))
	sql += fmt.Sprintf(" ORDER BY j.id DESC LIMIT $%d", len(args))

	rows, err := c.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("queue: list: %w", err)
	}
	jobs, err := pgx.CollectRows(rows, scanJob)
	if err != nil {
		return nil, fmt.Errorf("queue: list: %w", err)
	}
	return jobs, nil
}

// Retry makes a dead or cancelled job available now, with its original number
// of attempts to spend again. The attempt number carries on rising, so a stale
// worker from before can never pass for the new attempt.
func (c *Client) Retry(ctx context.Context, id int64) (JobRow, error) {
	job, err := c.transition(ctx, id, `UPDATE jobs j
		SET state = 'available', run_at = now(), max_attempts = attempt + allowance, finished_at = NULL
		WHERE j.id = $1 AND j.state IN ('dead', 'cancelled') RETURNING `+jobColumns)
	if err != nil {
		return JobRow{}, err
	}
	c.notifier.notify(ctx, job.Queue)
	return job, nil
}

// Cancel stops an available job from ever running. A job in any other state is
// left alone and ErrInvalidState returned.
func (c *Client) Cancel(ctx context.Context, id int64) (JobRow, error) {
	return c.transition(ctx, id, `UPDATE jobs j SET state = 'cancelled', finished_at = now()
		WHERE j.id = $1 AND j.state = 'available' RETURNING `+jobColumns)
}

func (c *Client) transition(ctx context.Context, id int64, sql string) (JobRow, error) {
	if id <= 0 {
		return JobRow{}, fmt.Errorf("%w: job id must be positive", ErrInvalid)
	}
	job, err := c.one(ctx, sql, id)
	if errors.Is(err, pgx.ErrNoRows) {
		current, err := c.Get(ctx, id)
		if err != nil {
			return JobRow{}, err
		}
		return JobRow{}, fmt.Errorf("%w: job %d is %s", ErrInvalidState, id, current.State)
	}
	if err != nil {
		return JobRow{}, fmt.Errorf("queue: update job: %w", err)
	}
	return job, nil
}

var allStates = []State{StateAvailable, StateRunning, StateCompleted, StateDead, StateCancelled}

// Stats counts jobs by queue and state. It reads the whole table, so poll it in
// seconds rather than milliseconds, and Prune.
func (c *Client) Stats(ctx context.Context) ([]QueueStats, error) {
	rows, err := c.pool.Query(ctx, `
		SELECT queue, state, count(*),
			count(*) FILTER (WHERE state = 'available' AND run_at > now()),
			coalesce(extract(epoch FROM now() - min(run_at) FILTER (WHERE state = 'available' AND run_at <= now())), 0)::float8
		FROM jobs GROUP BY queue, state ORDER BY queue`)
	if err != nil {
		return nil, fmt.Errorf("queue: stats: %w", err)
	}
	stats := []QueueStats{}
	var queue string
	var state State
	var count, scheduled int64
	var oldest float64
	_, err = pgx.ForEachRow(rows, []any{&queue, &state, &count, &scheduled, &oldest}, func() error {
		if len(stats) == 0 || stats[len(stats)-1].Queue != queue {
			s := QueueStats{Queue: queue, Counts: map[State]int64{}}
			for _, st := range allStates {
				s.Counts[st] = 0
			}
			stats = append(stats, s)
		}
		s := &stats[len(stats)-1]
		s.Counts[state] = count
		if state == StateAvailable {
			s.Scheduled, s.OldestDueSeconds = scheduled, oldest
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("queue: stats: %w", err)
	}
	return stats, nil
}

// Prune deletes up to limit jobs that were completed or cancelled more than
// olderThan ago, and returns how many. Dead jobs are kept for a person to look
// at. A pruned job's idempotency key can be used again.
func (c *Client) Prune(ctx context.Context, olderThan time.Duration, limit int) (int64, error) {
	if olderThan < 0 || limit <= 0 {
		return 0, fmt.Errorf("%w: prune needs a non-negative age and a positive limit", ErrInvalid)
	}
	tag, err := c.pool.Exec(ctx, `
		WITH old AS MATERIALIZED (
			SELECT id FROM jobs
			WHERE state IN ('completed', 'cancelled') AND finished_at <= now() - $1 * interval '1 second'
			LIMIT $2 FOR UPDATE SKIP LOCKED
		)
		DELETE FROM jobs USING old WHERE jobs.id = old.id`, olderThan.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("queue: prune: %w", err)
	}
	return tag.RowsAffected(), nil
}
