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

	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/internal/ledger"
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
		Metrics:      ledger.Recorder{Pool: pool, Worker: *id},
		OnError:      func(err error) { slog.Warn("worker", "id", *id, "error", err) },
	})
	w.Handle(ledger.Kind, func(ctx context.Context, job *queue.Job) error {
		var p ledger.Payload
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
			if err := ledger.Apply(ctx, tx, job, *id, p); err != nil {
				return err
			}
			if *mode == modeTx {
				return job.CompleteTx(ctx, tx)
			}
			return nil
		})
		if errors.Is(err, queue.ErrLeaseLost) {
			ledger.RecordFenced(pool, *id, ledger.CompleteTx, job)
		}
		return err
	})
	return w.Run(ctx)
}
