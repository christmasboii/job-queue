package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/queue"
)

const childCommand = "__worker"

func runChild(args []string) error {
	fs := flag.NewFlagSet(childCommand, flag.ExitOnError)
	id := fs.String("id", "", "worker id")
	schema := fs.String("schema", "", "schema")
	mode := fs.String("mode", "", "tx or naive")
	concurrency := fs.Int("concurrency", 15, "jobs at once")
	lease := fs.Duration("lease", 2*time.Second, "job lease")
	fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Handlers need a connection only for their short transaction, and all the
	// workers together must fit in Postgres's default of 100. The worker opens
	// up to four more of its own.
	pool, err := db.Open(ctx, os.Getenv("DATABASE_URL"), *schema, 5)
	if err != nil {
		return err
	}
	defer pool.Close()

	w := queue.NewWorker(pool, queue.WorkerConfig{
		ID:           *id,
		Concurrency:  *concurrency,
		Lease:        *lease,
		PollInterval: 100 * time.Millisecond,
		BackoffBase:  100 * time.Millisecond,
		BackoffMax:   time.Second,
		DrainTimeout: 10 * time.Second,
		Metrics:      recorder{pool, *id},
		OnError:      func(err error) { slog.Warn("worker", "id", *id, "error", err) },
	})
	w.Handle(jobKind, func(ctx context.Context, job *queue.Job) error {
		var p payload
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return err
		}
		select {
		case <-time.After(time.Duration(p.WorkUS) * time.Microsecond):
		case <-ctx.Done():
			return ctx.Err()
		}
		// The two modes differ only in where the completion happens.
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if err := applyEffect(ctx, tx, job.ID, job.Attempt, *id, p); err != nil {
				return err
			}
			if *mode == modeTx {
				return job.CompleteTx(ctx, tx)
			}
			return nil
		})
		if errors.Is(err, queue.ErrLeaseLost) {
			recordFenced(pool, *id, "complete_tx")
		}
		return err
	})
	return w.Run(ctx)
}

// recorder keeps the count of lost leases in the database, because a count in
// memory would die with the process.
type recorder struct {
	pool *pgxpool.Pool
	id   string
}

func (r recorder) JobFinished(_, _, outcome string, _ time.Duration) {
	if outcome == "lease_lost" {
		recordFenced(r.pool, r.id, "lease_lost")
	}
}
func (recorder) JobClaimed(string, string, time.Duration) {}
func (recorder) JobsReaped(int, int)                      {}

func recordFenced(pool *pgxpool.Pool, worker, how string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := insertFenced(ctx, pool, worker, how); err != nil {
		slog.Warn("record fenced completion", "error", err)
	}
}
