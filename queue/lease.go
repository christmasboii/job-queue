package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func (w *Worker) heartbeatLoop(ctx context.Context) {
	w.every(ctx, w.cfg.Lease/3, func() error {
		if err := w.heartbeat(ctx); err != nil {
			return fmt.Errorf("queue: heartbeat: %w", err)
		}
		return nil
	})
}

// heartbeatSQL renews the leases that are still ours. Locked rows are skipped:
// a job is locked for as long as its handler's transaction stays open after
// CompleteTx, and waiting for it would cost all the other jobs their leases.
// The reaper skips locked rows too, so such a job cannot be taken away. LATERAL
// is there for the reason given at resultSQL.
const heartbeatSQL = `
WITH r AS MATERIALIZED (
	SELECT * FROM unnest($1::bigint[], $2::int[]) r(id, attempt)
), ours AS MATERIALIZED (
	SELECT j.id FROM r CROSS JOIN LATERAL (
		SELECT id FROM jobs WHERE id = r.id AND attempt = r.attempt AND state = 'running' FOR UPDATE SKIP LOCKED
	) j
), renewed AS (
	UPDATE jobs j SET lease_expires_at = now() + $3 * interval '1 second' FROM ours WHERE j.id = ours.id
)
SELECT r.id, r.attempt, coalesce(j.state, '') FROM r LEFT JOIN jobs j ON j.id = r.id AND j.attempt = r.attempt`

func (w *Worker) heartbeat(ctx context.Context) error {
	var ids []int64
	var attempts []int32
	w.mu.Lock()
	for key, r := range w.runs {
		if !r.settled {
			ids, attempts = append(ids, key.id), append(attempts, int32(key.attempt))
		}
	}
	w.mu.Unlock()
	if len(ids) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, w.cfg.Lease/3)
	defer cancel()
	sent := time.Now()
	rows, err := w.db.Query(ctx, heartbeatSQL, ids, attempts, w.cfg.Lease.Seconds())
	if err != nil {
		return err
	}
	states := make(map[runKey]State, len(ids))
	var key runKey
	var state State
	_, err = pgx.ForEachRow(rows, []any{&key.id, &key.attempt, &state}, func() error {
		states[key] = state
		return nil
	})
	if err != nil {
		return err // the leases run on; each run's expiry timer guards it
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	for key, state := range states {
		r := w.runs[key]
		if r == nil {
			continue // finished meanwhile
		}
		if state == StateRunning {
			r.leaseEnd = sent.Add(w.cfg.Lease)
			r.expiry.Reset(time.Until(r.leaseEnd))
			continue
		}
		r.settled = true
		r.expiry.Stop()
		if state != StateCompleted { // completed by its own CompleteTx: let the handler finish
			r.cancel(ErrLeaseLost)
		}
	}
	return nil
}

const reapBatch = 1000

const reapSQL = `
WITH expired AS MATERIALIZED (
	SELECT id, attempt >= max_attempts AS spent FROM jobs
	WHERE state = 'running' AND lease_expires_at < now()
	LIMIT $3 FOR UPDATE SKIP LOCKED
), reaped AS (
	UPDATE jobs j SET
		state = CASE WHEN e.spent THEN 'dead' ELSE 'available' END,
		run_at = CASE WHEN e.spent THEN j.run_at ELSE now() + ` + backoffSQL + ` END,
		finished_at = CASE WHEN e.spent THEN now() END,
		last_error = format('lease expired: worker %s stopped renewing it during attempt %s', j.worker_id, j.attempt),
		lease_expires_at = NULL
	FROM expired e WHERE j.id = e.id
	RETURNING j.state
)
SELECT count(*) FILTER (WHERE state = 'available'), count(*) FILTER (WHERE state = 'dead') FROM reaped`

func (w *Worker) reapLoop(ctx context.Context) {
	limit := reapBatch
	w.every(ctx, w.cfg.ReapInterval, func() error {
		for {
			available, dead, err := w.reap(ctx, limit)
			if err != nil {
				// A database too slow for this batch would fail the same way forever.
				limit = max(limit/2, 1)
				return fmt.Errorf("queue: reaper: %w", err)
			}
			if available+dead > 0 {
				w.cfg.Metrics.JobsReaped(available, dead)
			}
			full := available+dead == limit
			limit = min(limit*2, reapBatch)
			if !full {
				return nil
			}
		}
	})
}

func (w *Worker) reap(ctx context.Context, limit int) (available, dead int, err error) {
	ctx, cancel := context.WithTimeout(ctx, w.statementTimeout())
	defer cancel()
	err = w.db.QueryRow(ctx, reapSQL, w.cfg.BackoffBase.Seconds(), w.cfg.BackoffMax.Seconds(), limit).
		Scan(&available, &dead)
	return available, dead, err
}

// listenLoop turns notifications into wakeups. It takes a connection out of the
// worker's pool for good, so that it competes with nothing.
func (w *Worker) listenLoop(ctx context.Context) {
	for failures := 0; ctx.Err() == nil; failures++ {
		listening, err := w.listen(ctx)
		if ctx.Err() != nil {
			return
		}
		w.cfg.OnError(fmt.Errorf("queue: listen: %w", err))
		if listening {
			failures = 0
		}
		sleep(ctx, retryDelay(failures))
	}
}

func (w *Worker) listen(ctx context.Context) (listening bool, err error) {
	conn, err := w.subscribe(ctx)
	if err != nil {
		return false, err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()
	signal(w.wake) // for whatever was enqueued while nobody was listening
	for {
		n, err := w.nextNotification(ctx, conn)
		if err != nil {
			return true, err
		}
		if n != nil && w.serves(n.Payload) {
			signal(w.wake)
		}
	}
}

func (w *Worker) subscribe(ctx context.Context) (*pgx.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, w.statementTimeout())
	defer cancel()
	pooled, err := w.db.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	var channel string
	if err = pooled.QueryRow(ctx, `SELECT `+channelSQL).Scan(&channel); err == nil {
		_, err = pooled.Exec(ctx, `LISTEN `+pgx.Identifier{channel}.Sanitize())
	}
	if err != nil {
		pooled.Release()
		return nil, err
	}
	return pooled.Hijack(), nil
}

// nextNotification returns nil if none came for a while and the server is still
// there. Silence alone does not tell a quiet server from one that is gone.
func (w *Worker) nextNotification(ctx context.Context, conn *pgx.Conn) (*pgconn.Notification, error) {
	quiet, cancel := context.WithTimeout(ctx, w.cfg.Lease/3)
	defer cancel()
	n, err := conn.WaitForNotification(quiet)
	if err == nil || ctx.Err() != nil || quiet.Err() == nil {
		return n, err
	}
	ping, cancel := context.WithTimeout(ctx, w.statementTimeout())
	defer cancel()
	return nil, conn.Ping(ping)
}
