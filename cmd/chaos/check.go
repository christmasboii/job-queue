package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// createTables makes the tables that jobs act on. effects has no unique
// constraint on job_id: a double effect must be visible, not prevented.
func createTables(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE accounts (id int PRIMARY KEY, balance bigint NOT NULL DEFAULT 0);
		INSERT INTO accounts (id) SELECT generate_series(0, %d);
		CREATE TABLE effects (
			job_id bigint NOT NULL, attempt int NOT NULL, worker text NOT NULL,
			amount bigint NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp());
		CREATE TABLE fenced (worker text NOT NULL, how text NOT NULL)`, accounts-1))
	return err
}

func applyEffect(ctx context.Context, tx pgx.Tx, job int64, attempt int, worker string, p payload) error {
	if _, err := tx.Exec(ctx, `INSERT INTO effects (job_id, attempt, worker, amount) VALUES ($1, $2, $3, $4)`,
		job, attempt, worker, p.Amount); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance + $2 WHERE id = $1`, p.Account, p.Amount)
	return err
}

func insertFenced(ctx context.Context, pool *pgxpool.Pool, worker, how string) error {
	_, err := pool.Exec(ctx, `INSERT INTO fenced (worker, how) VALUES ($1, $2)`, worker, how)
	return err
}

func unfinished(ctx context.Context, pool *pgxpool.Pool) (n int, err error) {
	err = pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE state IN ('available', 'running')`).Scan(&n)
	return n, err
}

func runningJobs(ctx context.Context, pool *pgxpool.Pool, worker string) ([]heldJob, error) {
	rows, err := pool.Query(ctx, `SELECT id, attempt FROM jobs WHERE state = 'running' AND worker_id = $1`, worker)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (h heldJob, err error) {
		err = row.Scan(&h.id, &h.attempt)
		return h, err
	})
}

// result is what the database says happened. Nothing in it comes from the
// memory of a process that took part.
type result struct {
	JobsInDatabase int `json:"jobs_in_database"`
	Completed      int `json:"completed"`
	Dead           int `json:"dead"`
	Running        int `json:"running"`
	Available      int `json:"available"`
	Cancelled      int `json:"cancelled"`

	EffectRows           int   `json:"effect_rows"`
	JobsWithoutEffect    int   `json:"jobs_without_effect"`
	JobsWithDoubleEffect int   `json:"jobs_with_double_effect"`
	ExtraEffects         int   `json:"extra_effects"`
	OrphanEffects        int   `json:"effects_without_job"`
	ExpectedBalance      int64 `json:"expected_balance"`
	ActualBalance        int64 `json:"actual_balance"`
	WrongAccounts        int   `json:"accounts_with_wrong_balance"`

	RedeliveredJobs int `json:"redelivered_jobs"`                                 // attempt > 1
	AfterError      int `json:"redelivered_jobs_whose_last_failure_was_an_error"` // not an expired lease
	Redeliveries    int `json:"redeliveries"`                                     // attempts beyond the first
	MaxAttempt      int `json:"max_attempt"`
	Fenced          int `json:"fenced_attempts"`       // attempts the engine reported as lease_lost
	FencedInTx      int `json:"fenced_tx_rolled_back"` // effects undone because CompleteTx refused
}

func verify(ctx context.Context, pool *pgxpool.Pool) (r result, err error) {
	err = pool.QueryRow(ctx, `
		WITH per_job AS (
			SELECT j.id, count(e.job_id) AS n
			FROM jobs j LEFT JOIN effects e ON e.job_id = j.id GROUP BY j.id
		), want AS (
			SELECT (payload->>'account')::int AS account, sum((payload->>'amount')::bigint) AS amount
			FROM jobs GROUP BY 1
		)
		SELECT
			(SELECT count(*) FROM jobs),
			(SELECT count(*) FROM jobs WHERE state = 'completed'),
			(SELECT count(*) FROM jobs WHERE state = 'dead'),
			(SELECT count(*) FROM jobs WHERE state = 'running'),
			(SELECT count(*) FROM jobs WHERE state = 'available'),
			(SELECT count(*) FROM jobs WHERE state = 'cancelled'),
			(SELECT count(*) FROM effects),
			(SELECT count(*) FROM per_job WHERE n = 0),
			(SELECT count(*) FROM per_job WHERE n > 1),
			(SELECT coalesce(sum(n - 1), 0)::bigint FROM per_job WHERE n > 1),
			(SELECT count(*) FROM effects e WHERE NOT EXISTS (SELECT 1 FROM jobs j WHERE j.id = e.job_id)),
			(SELECT coalesce(sum(amount), 0)::bigint FROM want),
			(SELECT sum(balance)::bigint FROM accounts),
			(SELECT count(*) FROM accounts a LEFT JOIN want w ON w.account = a.id
				WHERE a.balance <> coalesce(w.amount, 0)),
			(SELECT count(*) FROM jobs WHERE attempt > 1),
			(SELECT count(*) FROM jobs WHERE attempt > 1 AND last_error NOT LIKE 'lease expired%'),
			(SELECT coalesce(sum(attempt - 1), 0)::bigint FROM jobs WHERE attempt > 1),
			(SELECT coalesce(max(attempt), 0) FROM jobs),
			(SELECT count(*) FROM fenced WHERE how = 'lease_lost'),
			(SELECT count(*) FROM fenced WHERE how = 'complete_tx')`).Scan(
		&r.JobsInDatabase, &r.Completed, &r.Dead, &r.Running, &r.Available, &r.Cancelled,
		&r.EffectRows, &r.JobsWithoutEffect, &r.JobsWithDoubleEffect, &r.ExtraEffects, &r.OrphanEffects,
		&r.ExpectedBalance, &r.ActualBalance, &r.WrongAccounts,
		&r.RedeliveredJobs, &r.AfterError, &r.Redeliveries, &r.MaxAttempt, &r.Fenced, &r.FencedInTx)
	return r, err
}

type report struct {
	Config         config            `json:"config"`
	Durations      map[string]string `json:"durations"`
	Date           time.Time         `json:"date"`
	ElapsedSeconds float64           `json:"elapsed_seconds"`

	Enqueued      int   `json:"enqueued"` // acknowledged to the producer
	EnqueuedSum   int64 `json:"enqueued_sum"`
	WorkersUsed   int   `json:"worker_processes_started"`
	Kills         int   `json:"kills"`
	KillsWithJobs int   `json:"kills_that_hit_running_jobs"`
	JobsOrphaned  int   `json:"running_jobs_cut_off_by_kills"`
	Stalls        int   `json:"stalls"`
	StallsWith    int   `json:"stalls_that_hit_running_jobs"`
	StalledLost   int   `json:"stalled_jobs_taken_over_before_wakeup"`

	Result     result   `json:"result"`
	Violations []string `json:"violations"` // broken guarantees, expected in naive mode only
	Vacuous    []string `json:"vacuous"`    // faults that did not happen, so the run proves less
}

func newReport(c config, enq enqueued, f *fleet, r result, elapsed time.Duration) *report {
	rep := &report{
		Config: c, Date: time.Now().UTC().Truncate(time.Second), ElapsedSeconds: elapsed.Seconds(),
		Enqueued: enq.jobs, EnqueuedSum: enq.sum, WorkersUsed: f.spawned,
		Kills: f.kills, KillsWithJobs: f.killsWithJobs, JobsOrphaned: f.jobsOrphaned,
		Stalls: f.stalls, StallsWith: f.stallsWithJobs, StalledLost: f.stalledAsLost,
		Result: r, Violations: []string{}, Vacuous: []string{},
	}
	rep.Durations = map[string]string{
		"lease": c.Lease.String(), "load": c.Load.String(), "work_per_job": "0 to " + c.Work.String(),
		"mean_between_kills": c.KillEvery.String(), "mean_between_stalls": c.StallEvery.String(),
		"stall": (2 * c.Lease).String(),
	}

	check := func(list *[]string, bad bool, format string, args ...any) {
		if bad {
			*list = append(*list, fmt.Sprintf(format, args...))
		}
	}
	v := &rep.Violations
	check(v, r.JobsInDatabase != enq.jobs || enq.jobs != c.Jobs, "%d jobs wanted, %d acknowledged, %d stored", c.Jobs, enq.jobs, r.JobsInDatabase)
	check(v, r.Completed != r.JobsInDatabase, "%d of %d jobs completed (%d dead, %d running, %d available, %d cancelled)",
		r.Completed, r.JobsInDatabase, r.Dead, r.Running, r.Available, r.Cancelled)
	check(v, r.JobsWithoutEffect > 0, "%d jobs had no effect", r.JobsWithoutEffect)
	check(v, r.JobsWithDoubleEffect > 0, "%d jobs took effect more than once", r.JobsWithDoubleEffect)
	check(v, r.OrphanEffects > 0, "%d effects belong to no job", r.OrphanEffects)
	check(v, r.ActualBalance != enq.sum || r.ExpectedBalance != enq.sum, "balances add up to %d, want %d", r.ActualBalance, enq.sum)
	check(v, r.WrongAccounts > 0, "%d accounts have the wrong balance", r.WrongAccounts)

	check(&rep.Vacuous, f.killsWithJobs == 0, "no kill hit a running job")
	check(&rep.Vacuous, f.stalledAsLost == 0, "no stalled worker lost a job")
	check(&rep.Vacuous, r.RedeliveredJobs == 0, "no job was redelivered")
	return rep
}

// verdict fails tx mode on any violation, and any mode when the faults missed.
func (r *report) verdict() error {
	if len(r.Vacuous) > 0 {
		return fmt.Errorf("the run proves nothing: %v", r.Vacuous)
	}
	if len(r.Violations) == 0 {
		return nil
	}
	// Double effects are what naive mode is there to show. A lost job is a bug
	// in either mode.
	complete := r.Result.Completed == r.Config.Jobs && r.Result.JobsInDatabase == r.Config.Jobs &&
		r.Result.JobsWithoutEffect == 0
	if r.Config.Mode == modeNaive && complete {
		fmt.Fprintln(os.Stderr, "chaos: naive baseline, as expected:", r.Violations)
		return nil
	}
	return errors.New(fmt.Sprint(r.Violations))
}
