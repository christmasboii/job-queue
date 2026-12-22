package main

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/christmasboii/job-queue/internal/stats"
)

const (
	claimWorkers = 16
	claimBatch   = 10
)

type claimResult struct {
	Locking       string       `json:"locking"`
	Workers       int          `json:"workers"`
	Batch         int          `json:"batch"`
	JobsPerSecond stats.Spread `json:"jobs_per_second"`
	EmptyClaims   stats.Spread `json:"claims_that_got_nothing"`
}

// claim compares two locking clauses in one hand-written claim and complete
// loop. It does not use the engine, so that the clause is the only difference.
func (b *bench) claim(ctx context.Context) (any, error) {
	clauses := []string{"FOR UPDATE SKIP LOCKED", "FOR UPDATE"}
	rates, empty := map[string][]float64{}, map[string][]float64{}
	// Alternate, so that slow drift of the machine hits both alike.
	for range b.repeats {
		for _, clause := range clauses {
			rate, none, err := b.claimOnce(ctx, clause)
			if err != nil {
				return nil, err
			}
			rates[clause] = append(rates[clause], rate)
			empty[clause] = append(empty[clause], none)
		}
	}
	var out []claimResult
	for _, clause := range clauses {
		out = append(out, claimResult{clause, claimWorkers, claimBatch,
			stats.Summarize(rates[clause]), stats.Summarize(empty[clause])})
	}
	return map[string]any{
		"definition": "A minimal claim and complete loop written in the benchmark, not the engine. The two rows " +
			"differ only in the locking clause. Workers stop at the end of the window or when no backlog is left.",
		"loops": out,
	}, nil
}

func (b *bench) claimOnce(ctx context.Context, locking string) (perSecond, emptyClaims float64, err error) {
	total := 3 * b.drainJobs // more than either variant should finish in the window
	if err := b.preload(ctx, total); err != nil {
		return 0, 0, err
	}
	claim := `
		WITH picked AS (
			SELECT id FROM jobs WHERE state = 'available' AND queue = 'default' AND run_at <= now()
			ORDER BY priority DESC, run_at, id LIMIT $1 ` + locking + `
		)
		UPDATE jobs SET state = 'running', attempt = attempt + 1, started_at = now(),
			worker_id = 'bench', lease_expires_at = now() + interval '1 minute'
		FROM picked WHERE jobs.id = picked.id RETURNING jobs.id`
	var done, none atomic.Int64
	start := time.Now()
	err = parallel(ctx, claimWorkers, func(ctx context.Context) error {
		conn, err := b.pool.Acquire(ctx)
		if err != nil {
			return err
		}
		defer conn.Release()
		// A claim can come back empty while a backlog is left: a waiter in plain
		// FOR UPDATE finds that the rows it waited for are taken. So only the
		// total says when to stop.
		for time.Since(start) < b.window && done.Load() < int64(total) {
			rows, err := conn.Query(ctx, claim, claimBatch)
			if err != nil {
				return err
			}
			ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
			if err != nil {
				return err
			}
			if len(ids) == 0 {
				none.Add(1)
				continue
			}
			if _, err := conn.Exec(ctx, `
				UPDATE jobs SET state = 'completed', finished_at = now(), worker_id = NULL, lease_expires_at = NULL
				WHERE id = ANY($1) AND state = 'running'`, ids); err != nil {
				return err
			}
			done.Add(int64(len(ids)))
		}
		return nil
	})
	return float64(done.Load()) / time.Since(start).Seconds(), float64(none.Load()), err
}
