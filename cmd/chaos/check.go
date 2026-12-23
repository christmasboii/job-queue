package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/christmasboii/job-queue/internal/ledger"
)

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

	Result     ledger.Result `json:"result"`
	Violations []string      `json:"violations"` // broken guarantees, expected in naive mode only
	Vacuous    []string      `json:"vacuous"`    // faults that did not happen, so the run proves less
}

func newReport(c config, enq enqueued, f *fleet, r ledger.Result, elapsed time.Duration) *report {
	rep := &report{
		Config: c, Date: time.Now().UTC().Truncate(time.Second), ElapsedSeconds: elapsed.Seconds(),
		Enqueued: enq.jobs, EnqueuedSum: enq.sum, WorkersUsed: f.spawned,
		Kills: f.kills, KillsWithJobs: f.killsWithJobs, JobsOrphaned: f.jobsOrphaned,
		Stalls: f.stalls, StallsWith: f.stallsWithJobs, StalledLost: f.stalledAsLost,
		Result: r, Violations: r.Violations(c.Jobs, enq.jobs, enq.sum), Vacuous: []string{},
	}
	rep.Durations = map[string]string{
		"lease": c.Lease.String(), "load": c.Load.String(), "work_per_job": "0 to " + c.Work.String(),
		"mean_between_kills": c.KillEvery.String(), "mean_between_stalls": c.StallEvery.String(),
		"stall": (2 * c.Lease).String(),
	}

	vacuous := func(bad bool, why string) {
		if bad {
			rep.Vacuous = append(rep.Vacuous, why)
		}
	}
	vacuous(f.killsWithJobs == 0, "no kill hit a running job")
	vacuous(f.stalledAsLost == 0, "no stalled worker lost a job")
	vacuous(r.RedeliveredJobs == 0, "no job was redelivered")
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
