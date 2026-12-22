package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/internal/proc"
	"github.com/christmasboii/job-queue/internal/stats"
	"github.com/christmasboii/job-queue/queue"
)

const (
	noopKind     = "noop"
	childCommand = "__worker"
)

// parallel runs n copies of f and returns the first error, which also ends the
// context of the others.
func parallel(ctx context.Context, n int, f func(context.Context) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			if err := f(ctx); err != nil {
				cancel(err)
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

type enqueueResult struct {
	Producers     int          `json:"producers"`
	JobsPerCall   int          `json:"jobs_per_call"`
	JobsPerSecond stats.Spread `json:"jobs_per_second"`
}

func (b *bench) enqueue(ctx context.Context) (any, error) {
	var out []enqueueResult
	for _, c := range []struct{ producers, batch int }{{1, 1}, {16, 1}, {4, 100}, {4, 1000}} {
		rate, err := b.repeat(func() (float64, error) { return b.enqueueOnce(ctx, c.producers, c.batch) })
		if err != nil {
			return nil, err
		}
		out = append(out, enqueueResult{c.producers, c.batch, rate})
	}
	return out, nil
}

func (b *bench) enqueueOnce(ctx context.Context, producers, batch int) (float64, error) {
	if err := b.clear(ctx); err != nil {
		return 0, err
	}
	client := queue.NewClient(b.pool)
	jobs := make([]queue.EnqueueParams, batch)
	for i := range jobs {
		jobs[i].Kind = noopKind
	}
	var sent atomic.Int64
	start := time.Now()
	err := parallel(ctx, producers, func(ctx context.Context) error {
		for time.Since(start) < b.window {
			var err error
			if batch == 1 {
				_, err = client.Enqueue(ctx, jobs[0])
			} else {
				_, err = client.EnqueueBatch(ctx, jobs)
			}
			if err != nil {
				return err
			}
			sent.Add(int64(batch))
		}
		return nil
	})
	return float64(sent.Load()) / time.Since(start).Seconds(), err
}

type drainResult struct {
	Processes     int          `json:"processes"`
	Concurrency   int          `json:"concurrency_per_process"`
	Transactional bool         `json:"handlers_use_complete_tx"`
	Backlog       int          `json:"backlog"`
	JobsPerSecond stats.Spread `json:"jobs_per_second"`
}

// drain has real worker processes empty a backlog of jobs that do nothing. The
// rate runs from the first claim to the last completion by the database clock,
// so it leaves out process start-up but includes the ramp between processes.
func (b *bench) drain(ctx context.Context) (any, error) {
	var out []drainResult
	// Slow set-ups get a smaller share of the backlog, to keep the runs short.
	for _, c := range []struct {
		procs, conc, share int
		tx                 bool
	}{{1, 1, 20, false}, {1, 10, 3, false}, {1, 50, 1, false}, {2, 25, 1, false}, {4, 25, 1, false}, {1, 50, 2, true}, {4, 25, 2, true}} {
		n := max(b.drainJobs/c.share, 1)
		rate, err := b.repeat(func() (float64, error) { return b.drainOnce(ctx, c.procs, c.conc, n, c.tx) })
		if err != nil {
			return nil, err
		}
		out = append(out, drainResult{c.procs, c.conc, c.tx, n, rate})
	}
	return out, nil
}

func (b *bench) drainOnce(ctx context.Context, procs, conc, jobs int, tx bool) (float64, error) {
	if err := b.preload(ctx, jobs); err != nil {
		return 0, err
	}
	if err := os.Setenv("DATABASE_URL", b.url); err != nil {
		return 0, err
	}
	for range procs {
		child, err := proc.Start(childCommand, "-schema", b.schema, "-concurrency", strconv.Itoa(conc), "-tx="+strconv.FormatBool(tx))
		if err != nil {
			return 0, err
		}
		defer child.Kill()
	}
	if err := b.waitForDone(ctx, jobs, 2*time.Minute); err != nil {
		return 0, err
	}
	var seconds float64
	var repeated int
	err := b.pool.QueryRow(ctx, `
		SELECT extract(epoch FROM max(finished_at) - min(started_at))::float8, count(*) FILTER (WHERE attempt > 1)
		FROM jobs`).Scan(&seconds, &repeated)
	if err == nil && repeated > 0 {
		err = fmt.Errorf("%d jobs ran more than once in a run without faults", repeated)
	}
	return float64(jobs) / seconds, err
}

// waitForDone polls until n jobs are completed.
func (b *bench) waitForDone(ctx context.Context, n int, limit time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	for {
		var done int
		if err := b.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE state = 'completed'`).Scan(&done); err != nil {
			return err
		}
		if done >= n {
			return nil
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return fmt.Errorf("%d of %d jobs done: %w", done, n, ctx.Err())
		}
	}
}

func runChild(args []string) error {
	fs := flag.NewFlagSet(childCommand, flag.ExitOnError)
	schema := fs.String("schema", "", "schema")
	concurrency := fs.Int("concurrency", 10, "jobs at once")
	tx := fs.Bool("tx", false, "complete each job in a transaction of its own")
	fs.Parse(args)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := db.Open(ctx, os.Getenv("DATABASE_URL"), *schema, 16)
	if err != nil {
		return err
	}
	defer pool.Close()
	w := queue.NewWorker(pool, queue.WorkerConfig{Concurrency: *concurrency})
	w.Handle(noopKind, func(ctx context.Context, job *queue.Job) error {
		if !*tx {
			return nil
		}
		return pgx.BeginFunc(ctx, pool, func(t pgx.Tx) error { return job.CompleteTx(ctx, t) })
	})
	return w.Run(ctx)
}
