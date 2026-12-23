package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// What to do with a job whose attempt is over.
const (
	opComplete = "complete"
	opFail     = "fail"    // retry, or dead when attempts are used up
	opKill     = "kill"    // dead
	opRelease  = "release" // available again, without counting the attempt
)

// Outcomes reported to Metrics.
const (
	outcomeCompleted = "completed"
	outcomeRetried   = "retried"
	outcomeDead      = "dead"
	outcomeLeaseLost = "lease_lost"
)

type result struct {
	op, err string
	took    time.Duration
	unsure  bool // sent before, without learning whether it was applied
}

// finish queues a run's result for resultLoop. Only the first result counts:
// a handler that ignored a shutdown may return after its job was released.
func (w *Worker) finish(r *run, res result) {
	res.took = time.Since(r.started)
	w.mu.Lock()
	first := r.result == nil
	if first {
		r.result = &res
		w.results = append(w.results, r)
	}
	w.mu.Unlock()
	if first {
		signal(w.resultsIn)
	}
}

// resultLoop writes results until drained is closed and none are left. It
// writes at once when idle; what arrives during a write goes into the next, so
// batches grow with load and add no delay of their own.
func (w *Worker) resultLoop(ctx context.Context, drained <-chan struct{}) {
	failures, stopping := 0, false
	var lastWarned time.Time
	var giveUp time.Time // on results that still cannot be written, once stopping
	for {
		select {
		case <-drained:
			drained, stopping = nil, true
			giveUp = time.Now().Add(w.cfg.Lease)
		default:
		}
		w.mu.Lock()
		batch := w.results
		w.results = nil
		held := len(w.runs)
		w.mu.Unlock()

		if len(batch) == 0 {
			if stopping && held == 0 {
				return
			}
			select {
			case <-w.resultsIn:
			case <-drained:
				drained, stopping = nil, true
				giveUp = time.Now().Add(w.cfg.Lease)
			}
			continue
		}
		busy, err := w.writeResults(ctx, batch)
		if err == nil {
			failures = 0
			if len(busy) > 0 && stopping && time.Now().After(giveUp) {
				// Handlers that returned and left a transaction open. It ends
				// with the process at the latest, and then the reaper of
				// another worker takes the job, unless it was committed.
				w.cfg.OnError(fmt.Errorf("queue: shutting down with %d finished jobs locked by open transactions", len(busy)))
				for _, r := range busy {
					w.resolve(r, outcomeLeaseLost)
				}
			} else if len(busy) > 0 {
				if stuck := w.lockedTooLong(busy); stuck > 0 && time.Since(lastWarned) > w.cfg.Lease {
					lastWarned = time.Now()
					w.cfg.OnError(fmt.Errorf("queue: %d finished jobs are locked by open transactions: did a handler not commit or roll back?", stuck))
				}
				time.AfterFunc(20*time.Millisecond, func() { w.requeue(busy) })
			}
			continue
		}
		w.cfg.OnError(fmt.Errorf("queue: writing %d job results: %w", len(batch), err))
		for _, r := range batch {
			r.result.unsure = true
		}
		w.requeue(batch)
		// While the worker lives, keep trying: with the database down nobody
		// else can take these jobs either, and the write is fenced. A shutdown
		// waits only as long as the leases are good, and at most one lease:
		// heartbeats may succeed where result writes fail.
		if stopping {
			w.abandonExpired(time.Now().After(giveUp))
		}
		time.Sleep(retryDelay(failures))
		failures++
	}
}

// lockedTooLong counts the runs whose handlers returned more than a lease ago.
func (w *Worker) lockedTooLong(rs []*run) (n int) {
	for _, r := range rs {
		if time.Since(r.started.Add(r.result.took)) > w.cfg.Lease {
			n++
		}
	}
	return n
}

func (w *Worker) requeue(rs []*run) {
	w.mu.Lock()
	w.results = append(w.results, rs...)
	w.mu.Unlock()
	signal(w.resultsIn)
}

// abandonExpired drops the results of jobs whose leases ran out, or all of them.
func (w *Worker) abandonExpired(all bool) {
	w.mu.Lock()
	batch := w.results
	w.results = nil
	w.mu.Unlock()
	var keep []*run
	for _, r := range batch {
		w.mu.Lock()
		expired := time.Now().After(r.leaseEnd)
		w.mu.Unlock()
		if all || expired {
			w.resolve(r, outcomeLeaseLost)
		} else {
			keep = append(keep, r)
		}
	}
	w.requeue(keep)
}

// backoffSQL is the delay before the next attempt of job j, given base and
// maximum seconds as $1 and $2. The exponent counts the attempts spent from the
// current allowance, so neither a manual retry nor a release inflates it.
const backoffSQL = `least($2::float8, $1::float8 * power(2::float8,
	least(greatest(j.attempt - (j.max_attempts - j.allowance), 1) - 1, 60))) * (0.5 + random() * 0.5) * interval '1 second'`

// resultSQL applies results to the jobs that are still ours. A row somebody has
// locked is skipped, because the wait could be as long as a handler's forgotten
// transaction and would hold up every other job. The second half of
// the answer shows the jobs as they were before, to tell why a result was not
// applied. (Joining the halves here would be quadratic in the batch.)
//
// LATERAL makes the planner look up one job for each result. Given a plain join
// and statistics from a moment when nothing was running, it read all the running
// jobs first and compared every one with every result.
const resultSQL = `
WITH r AS MATERIALIZED (
	SELECT * FROM unnest($3::bigint[], $4::int[], $5::text[], $6::text[]) r(id, attempt, op, err)
), ours AS MATERIALIZED (
	SELECT j.id, r.op, r.err, CASE
			WHEN r.op = 'complete' THEN 'completed'
			WHEN r.op = 'kill' OR r.op = 'fail' AND j.attempt >= j.max_attempts THEN 'dead'
			ELSE 'available' END AS new_state
	FROM r CROSS JOIN LATERAL (
		SELECT * FROM jobs WHERE id = r.id AND attempt = r.attempt AND state = 'running' FOR UPDATE SKIP LOCKED
	) j
), done AS (
	UPDATE jobs j SET
		state = o.new_state,
		run_at = CASE WHEN o.op = 'fail' AND o.new_state = 'available' THEN now() + ` + backoffSQL + ` ELSE j.run_at END,
		max_attempts = j.max_attempts + (o.op = 'release')::int,
		last_error = coalesce(nullif(o.err, ''), j.last_error),
		lease_expires_at = NULL,
		finished_at = CASE WHEN o.new_state <> 'available' THEN now() END
	FROM ours o WHERE j.id = o.id
	RETURNING j.id, j.attempt, j.state, j.queue, o.op
)
SELECT id, attempt, state, true, true, CASE WHEN op = 'release' THEN pg_notify(` + channelSQL + `, queue)::text END FROM done
UNION ALL
SELECT r.id, r.attempt, j.state, false, j.attempt = r.attempt, NULL FROM r JOIN jobs j ON j.id = r.id`

// writeResults records a batch in one statement and returns the runs to try
// again because their rows were locked.
func (w *Worker) writeResults(ctx context.Context, batch []*run) (busy []*run, err error) {
	ctx, cancel := context.WithTimeout(ctx, w.statementTimeout())
	defer cancel()
	n := len(batch)
	ids, attempts, ops, errs := make([]int64, n), make([]int32, n), make([]string, n), make([]string, n)
	for i, r := range batch {
		ids[i], attempts[i], ops[i], errs[i] = r.job.ID, int32(r.job.Attempt), r.result.op, r.result.err
	}
	rows, err := w.db.Query(ctx, resultSQL, w.cfg.BackoffBase.Seconds(), w.cfg.BackoffMax.Seconds(), ids, attempts, ops, errs)
	if err != nil {
		return nil, err
	}
	type jobSeen struct {
		state       State
		sameAttempt bool
	}
	written, seen := map[runKey]State{}, map[runKey]jobSeen{}
	var key runKey
	var job jobSeen
	var isWritten bool
	var notified *string
	_, err = pgx.ForEachRow(rows, []any{&key.id, &key.attempt, &job.state, &isWritten, &job.sameAttempt, &notified}, func() error {
		if isWritten {
			written[key] = job.state
		} else {
			seen[key] = job
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, r := range batch {
		state, ok := written[r.key()]
		if before := seen[r.key()]; !ok && before.sameAttempt {
			switch {
			case before.state == StateRunning:
				busy = append(busy, r)
				continue
			case before.state == StateCompleted, r.result.unsure && r.result.op != opComplete:
				// Only this attempt can have completed it: by CompleteTx, or by
				// an earlier write whose answer was lost. The same goes for the
				// other results, but only if there was an earlier write.
				state = before.state
			}
		}
		w.resolve(r, outcomeOf(state))
	}
	return busy, nil
}

func outcomeOf(s State) string {
	switch s {
	case StateCompleted:
		return outcomeCompleted
	case StateAvailable:
		return outcomeRetried
	case StateDead:
		return outcomeDead
	}
	return outcomeLeaseLost
}

// resolve forgets a run whose fate is known.
func (w *Worker) resolve(r *run, outcome string) {
	w.mu.Lock()
	delete(w.runs, r.key())
	r.expiry.Stop()
	w.mu.Unlock()
	signal(w.slotFreed)
	r.cancel(nil)
	w.cfg.Metrics.JobFinished(r.job.Queue, r.job.Kind, outcome, r.result.took)
}
