package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	maxNameLen     = 255
	maxMaxAttempts = 1_000_000
)

// Enqueue stores a job and returns once it is committed.
func (c *Client) Enqueue(ctx context.Context, p EnqueueParams) (EnqueueResult, error) {
	res, err := c.EnqueueBatch(ctx, []EnqueueParams{p})
	if err != nil {
		return EnqueueResult{}, err
	}
	return res[0], nil
}

// EnqueueTx stores a job as part of the caller's transaction: the job exists
// if and only if tx commits.
func (c *Client) EnqueueTx(ctx context.Context, tx Tx, p EnqueueParams) (EnqueueResult, error) {
	return enqueueTx(ctx, tx, p)
}

func enqueueTx(ctx context.Context, tx Tx, p EnqueueParams) (EnqueueResult, error) {
	ps, err := normalize([]EnqueueParams{p})
	if err != nil {
		return EnqueueResult{}, err
	}
	res, err := insertJobs(ctx, tx, ps, true)
	if err != nil {
		return EnqueueResult{}, err
	}
	return res[0], nil
}

// EnqueueBatch stores all jobs or none. Results are in input order. When an
// idempotency key appears twice in ps, the first wins and the rest are
// reported as duplicates of it.
func (c *Client) EnqueueBatch(ctx context.Context, ps []EnqueueParams) ([]EnqueueResult, error) {
	ps, err := normalize(ps)
	if err != nil {
		return nil, err
	}
	if len(ps) == 0 {
		return []EnqueueResult{}, nil
	}
	res, err := insertJobs(ctx, c.pool, ps, false)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	var due []string
	for i, r := range res {
		if !r.Duplicate && !ps[i].RunAt.After(now) {
			due = append(due, r.Job.Queue)
		}
	}
	c.notifier.notify(ctx, due...)
	return res, nil
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Ids are drawn in input order, so equal run_at stays first in first out. Rows
// are inserted in key order, so concurrent batches with common keys wait for
// each other instead of deadlocking.
const insertSQL = `
WITH input AS MATERIALIZED (
	SELECT nextval('jobs_id_seq') AS id, i.*
	FROM unnest($1::text[], $2::text[], $3::text[], $4::int2[], $5::timestamptz[], $6::int[], $7::text[])
		WITH ORDINALITY AS i(queue, kind, payload, priority, run_at, max_attempts, key, ord)
), ins AS (
	INSERT INTO jobs (id, queue, kind, payload, priority, run_at, max_attempts, allowance, idempotency_key)
	SELECT id, queue, kind, payload::jsonb, priority, coalesce(run_at, now()), max_attempts, max_attempts, key
	FROM input ORDER BY queue, key, ord
	ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
	RETURNING *
)
SELECT i.ord, CASE WHEN $8 AND j.run_at <= now() THEN pg_notify(` + channelSQL + `, j.queue)::text END, ` + jobColumns + `
FROM input i JOIN ins j ON j.id = i.id`

// insertJobs expects normalized params. inTx makes the statement itself notify
// workers, because only the caller will know when the transaction commits.
func insertJobs(ctx context.Context, db querier, ps []EnqueueParams, inTx bool) ([]EnqueueResult, error) {
	type jobKey struct{ queue, key string }
	out := make([]EnqueueResult, len(ps))
	todo := make([]int, len(ps))
	for i := range todo {
		todo[i] = i
	}
	// More than one round is needed only if an existing job is pruned between
	// the insert that conflicts with it and the lookup.
	for range 5 {
		n := len(todo)
		queues, kinds, payloads := make([]string, n), make([]string, n), make([]string, n)
		priorities, maxAttempts := make([]int16, n), make([]int32, n)
		runAts, keys := make([]*time.Time, n), make([]*string, n)
		for i, at := range todo {
			p := &ps[at]
			queues[i], kinds[i], payloads[i] = p.Queue, p.Kind, string(p.Payload)
			priorities[i], maxAttempts[i] = p.Priority, int32(p.MaxAttempts)
			if !p.RunAt.IsZero() {
				runAts[i] = &p.RunAt
			}
			if p.IdempotencyKey != "" {
				keys[i] = &p.IdempotencyKey
			}
		}
		rows, err := db.Query(ctx, insertSQL, queues, kinds, payloads, priorities, runAts, maxAttempts, keys, inTx)
		if err != nil {
			return nil, enqueueError(err)
		}
		inserted := make([]bool, n)
		var ord int64
		var notified *string
		var job JobRow
		_, err = pgx.ForEachRow(rows, append([]any{&ord, &notified}, job.fields()...), func() error {
			inserted[ord-1] = true
			out[todo[ord-1]] = EnqueueResult{Job: job}
			job = JobRow{} // the next row must not write into this one's payload
			return nil
		})
		if err != nil {
			return nil, enqueueError(err)
		}

		var conflicts []int
		var dupQueues, dupKeys []string
		for i, at := range todo {
			if !inserted[i] {
				conflicts = append(conflicts, at)
				dupQueues = append(dupQueues, ps[at].Queue)
				dupKeys = append(dupKeys, ps[at].IdempotencyKey)
			}
		}
		if len(conflicts) == 0 {
			return out, nil
		}
		rows, err = db.Query(ctx, `SELECT `+jobColumns+` FROM jobs j
			WHERE (j.queue, j.idempotency_key) IN (SELECT * FROM unnest($1::text[], $2::text[]))`, dupQueues, dupKeys)
		if err != nil {
			return nil, fmt.Errorf("queue: enqueue: %w", err)
		}
		existing, err := pgx.CollectRows(rows, scanJob)
		if err != nil {
			return nil, fmt.Errorf("queue: enqueue: %w", err)
		}
		byKey := make(map[jobKey]JobRow, len(existing))
		for _, j := range existing {
			byKey[jobKey{j.Queue, *j.IdempotencyKey}] = j
		}
		todo = todo[:0]
		for _, at := range conflicts {
			if j, ok := byKey[jobKey{ps[at].Queue, ps[at].IdempotencyKey}]; ok {
				out[at] = EnqueueResult{Job: j, Duplicate: true}
			} else {
				todo = append(todo, at)
			}
		}
		if len(todo) == 0 {
			return out, nil
		}
	}
	return nil, errors.New("queue: enqueue: jobs with the same idempotency key keep appearing and disappearing")
}

// enqueueError marks data Postgres refused (class 22, such as a number jsonb
// cannot hold, and class 54, limits exceeded) as the caller's mistake.
func enqueueError(err error) error {
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && (strings.HasPrefix(pg.Code, "22") || strings.HasPrefix(pg.Code, "54")) {
		return fmt.Errorf("%w: %s", ErrInvalid, pg.Message)
	}
	return fmt.Errorf("queue: enqueue: %w", err)
}

// normalize validates ps and returns a copy with the defaults filled in.
func normalize(ps []EnqueueParams) ([]EnqueueParams, error) {
	out := make([]EnqueueParams, len(ps))
	for i, p := range ps {
		if p.Queue == "" {
			p.Queue = DefaultQueue
		}
		if p.MaxAttempts == 0 {
			p.MaxAttempts = DefaultMaxAttempts
		}
		if len(p.Payload) == 0 {
			p.Payload = json.RawMessage(`{}`)
		}
		if err := p.validate(); err != nil {
			if len(ps) > 1 {
				err = fmt.Errorf("job %d: %w", i, err)
			}
			return nil, err
		}
		out[i] = p
	}
	return out, nil
}

func (p *EnqueueParams) validate() error {
	if p.Kind == "" {
		return fmt.Errorf("%w: kind is required", ErrInvalid)
	}
	for _, f := range []struct{ name, value string }{
		{"queue", p.Queue}, {"kind", p.Kind}, {"idempotency key", p.IdempotencyKey},
	} {
		if err := validText(f.name, f.value); err != nil {
			return err
		}
	}
	if p.MaxAttempts < 1 || p.MaxAttempts > maxMaxAttempts {
		return fmt.Errorf("%w: max attempts must be between 1 and %d", ErrInvalid, maxMaxAttempts)
	}
	if !json.Valid(p.Payload) || !utf8.Valid(p.Payload) {
		return fmt.Errorf("%w: payload is not valid JSON", ErrInvalid)
	}
	if hasEscapedNUL(p.Payload) {
		return fmt.Errorf(`%w: payload contains \u0000, which Postgres cannot store`, ErrInvalid)
	}
	return nil
}

func validText(name, s string) error {
	if len(s) > maxNameLen {
		return fmt.Errorf("%w: %s is longer than %d bytes", ErrInvalid, name, maxNameLen)
	}
	if !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
		return fmt.Errorf("%w: %s must be UTF-8 without NUL", ErrInvalid, name)
	}
	return nil
}

func hasEscapedNUL(doc []byte) bool {
	for i := 0; i < len(doc); i++ {
		if doc[i] == '\\' {
			if bytes.HasPrefix(doc[i:], []byte(`\u0000`)) {
				return true
			}
			i++ // skip the escaped character, which may itself be a backslash
		}
	}
	return false
}

// channelSQL names the LISTEN channel after the jobs table itself, so queues in
// different schemas of one database never wake each other.
const channelSQL = `'job_queue_' || 'jobs'::regclass::oid`

// notifier wakes workers after a commit. Notifying inside the enqueue
// transaction would be simpler, but Postgres serializes the commits of all
// notifying transactions, which caps enqueue throughput. Notifications that
// arrive while one is being sent are merged into the next.
type notifier struct {
	pool    *pgxpool.Pool
	mu      sync.Mutex
	sending bool
	pending map[string]bool
}

func (n *notifier) notify(ctx context.Context, queues ...string) {
	if len(queues) == 0 {
		return
	}
	n.mu.Lock()
	if n.pending == nil {
		n.pending = map[string]bool{}
	}
	for _, q := range queues {
		n.pending[q] = true
	}
	if n.sending {
		n.mu.Unlock()
		return
	}
	n.sending = true
	n.mu.Unlock()

	// Send our own before returning, so that a process that enqueues and exits
	// still wakes the workers. Whatever others added meanwhile must not hold us up.
	if n.sendPending(ctx) {
		go func() {
			for n.sendPending(context.Background()) {
			}
		}()
	}
}

// sendPending reports whether more arrived while it was sending. Errors are
// dropped because workers also poll.
func (n *notifier) sendPending(ctx context.Context) (more bool) {
	n.mu.Lock()
	queues := make([]string, 0, len(n.pending))
	for q := range n.pending {
		queues = append(queues, q)
	}
	clear(n.pending)
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, _ = n.pool.Exec(ctx, `SELECT pg_notify(`+channelSQL+`, q) FROM unnest($1::text[]) q`, queues)

	n.mu.Lock()
	defer n.mu.Unlock()
	n.sending = len(n.pending) > 0
	return n.sending
}
