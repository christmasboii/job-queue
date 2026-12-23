// Package ledger is the workload of the fault tests: every job adds an amount to
// an account, so that lost and repeated work can be seen in the database.
package ledger

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/christmasboii/job-queue/queue"
)

const (
	Accounts = 1000
	Kind     = "transfer"
)

// How a stale attempt was refused.
const (
	LeaseLost  = "lease_lost"  // the engine's own result write
	CompleteTx = "complete_tx" // a handler's transaction, which rolled back
)

type Payload struct {
	Account int   `json:"account"`
	Amount  int64 `json:"amount"`
	WorkUS  int64 `json:"work_us"`
}

// CreateTables makes the tables that jobs act on. effects has no unique
// constraint on job_id: a double effect must be visible, not prevented.
func CreateTables(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE accounts (id int PRIMARY KEY, balance bigint NOT NULL DEFAULT 0);
		INSERT INTO accounts (id) SELECT generate_series(0, %d);
		CREATE TABLE effects (
			job_id bigint NOT NULL, attempt int NOT NULL, worker text NOT NULL,
			amount bigint NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp());
		CREATE TABLE fenced (
			worker text NOT NULL, how text NOT NULL, job_id bigint, attempt int,
			at timestamptz NOT NULL DEFAULT clock_timestamp())`, Accounts-1))
	return err
}

// Apply writes the effect of a job.
func Apply(ctx context.Context, tx pgx.Tx, job *queue.Job, worker string, p Payload) error {
	if _, err := tx.Exec(ctx, `INSERT INTO effects (job_id, attempt, worker, amount) VALUES ($1, $2, $3, $4)`,
		job.ID, job.Attempt, worker, p.Amount); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance + $2 WHERE id = $1`, p.Account, p.Amount)
	return err
}

// RecordFenced notes a refused completion in the database, because a count in
// memory would die with the process. job is nil where only the outcome is known.
func RecordFenced(pool *pgxpool.Pool, worker, how string, job *queue.Job) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var id *int64
	var attempt *int
	if job != nil {
		id, attempt = &job.ID, &job.Attempt
	}
	if _, err := pool.Exec(ctx, `INSERT INTO fenced (worker, how, job_id, attempt) VALUES ($1, $2, $3, $4)`,
		worker, how, id, attempt); err != nil {
		slog.Warn("record fenced completion", "error", err)
	}
}

// Recorder is a queue.Metrics that records lost leases.
type Recorder struct {
	Pool   *pgxpool.Pool
	Worker string
}

func (r Recorder) JobFinished(_, _, outcome string, _ time.Duration) {
	if outcome == "lease_lost" {
		RecordFenced(r.Pool, r.Worker, LeaseLost, nil)
	}
}
func (Recorder) JobClaimed(string, string, time.Duration) {}
func (Recorder) JobsReaped(int, int)                      {}

// Result is what the database says happened. Nothing in it comes from the
// memory of a process that took part.
type Result struct {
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

// Verify reads the outcome from the database.
func Verify(ctx context.Context, pool *pgxpool.Pool) (r Result, err error) {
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

// Violations lists the broken guarantees, given how many jobs were wanted and
// what the producer was told is stored.
func (r Result) Violations(want, acked int, sum int64) []string {
	v := []string{}
	check := func(bad bool, format string, args ...any) {
		if bad {
			v = append(v, fmt.Sprintf(format, args...))
		}
	}
	check(r.JobsInDatabase != acked || acked != want, "%d jobs wanted, %d acknowledged, %d stored", want, acked, r.JobsInDatabase)
	check(r.Completed != r.JobsInDatabase, "%d of %d jobs completed (%d dead, %d running, %d available, %d cancelled)",
		r.Completed, r.JobsInDatabase, r.Dead, r.Running, r.Available, r.Cancelled)
	check(r.JobsWithoutEffect > 0, "%d jobs had no effect", r.JobsWithoutEffect)
	check(r.JobsWithDoubleEffect > 0, "%d jobs took effect more than once", r.JobsWithDoubleEffect)
	check(r.OrphanEffects > 0, "%d effects belong to no job", r.OrphanEffects)
	check(r.ActualBalance != sum || r.ExpectedBalance != sum, "balances add up to %d, want %d", r.ActualBalance, sum)
	check(r.WrongAccounts > 0, "%d accounts have the wrong balance", r.WrongAccounts)
	return v
}
