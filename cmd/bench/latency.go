package main

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/internal/stats"
	"github.com/christmasboii/job-queue/queue"
)

// percentiles are in milliseconds, each summarised over the repeats.
type percentiles struct {
	P50 stats.Spread `json:"p50_ms"`
	P95 stats.Spread `json:"p95_ms"`
	P99 stats.Spread `json:"p99_ms"`
	Max stats.Spread `json:"max_ms"`
}

type latencyResult struct {
	Rate        int          `json:"arrivals_per_second"`
	JobsPerRun  int          `json:"jobs_per_run"`
	Concurrency int          `json:"worker_concurrency"`
	EnqueueRate stats.Spread `json:"achieved_enqueues_per_second"`
	ToStart     percentiles  `json:"to_handler_start"`
	ToDone      percentiles  `json:"to_completion"`
}

const latencyConcurrency = 50

// latency sends jobs on a fixed timetable that does not slow down when the
// queue does, and measures from the time each job should have been sent.
// Measuring from the actual send would hide the delay whenever the system
// falls behind (coordinated omission).
func (b *bench) latency(ctx context.Context) (any, error) {
	var out []latencyResult
	for _, rate := range []int{100, 500, 1000} {
		n := max(int(float64(rate)*b.window.Seconds()), 1)
		var achieved []float64
		var start, done [][]float64
		for range b.repeats {
			r, err := b.latencyOnce(ctx, rate, n)
			if err != nil {
				return nil, fmt.Errorf("at %d/s: %w", rate, err)
			}
			achieved = append(achieved, r.achieved)
			start = append(start, r.toStart)
			done = append(done, r.toDone)
		}
		out = append(out, latencyResult{rate, n, latencyConcurrency, stats.Summarize(achieved), summarize(start), summarize(done)})
	}
	return map[string]any{
		"definition": "From the time a job was due to be sent until its handler starts, and until finished_at. " +
			"finished_at is stamped as the completing statement begins, so it leaves out that statement's own run time and commit.",
		"rates": out,
	}, nil
}

func summarize(runs [][]float64) percentiles {
	at := func(p float64) stats.Spread {
		var v []float64
		for _, sorted := range runs {
			v = append(v, stats.Percentile(sorted, p))
		}
		return stats.Summarize(v)
	}
	return percentiles{at(50), at(95), at(99), at(100)}
}

type latencyRun struct {
	achieved        float64
	toStart, toDone []float64 // ascending, ms
}

func (b *bench) latencyOnce(ctx context.Context, rate, n int) (latencyRun, error) {
	var r latencyRun
	if err := b.clear(ctx); err != nil {
		return r, err
	}
	pool, err := db.Open(ctx, b.url, b.schema, 0)
	if err != nil {
		return r, err
	}
	defer pool.Close()

	started := make([]time.Time, n) // each element is written by one handler
	w := queue.NewWorker(pool, queue.WorkerConfig{Concurrency: latencyConcurrency})
	w.Handle(noopKind, func(_ context.Context, job *queue.Job) error {
		now := time.Now()
		var i int
		if err := json.Unmarshal(job.Payload, &i); err != nil {
			return queue.Permanent(err)
		}
		started[i] = now
		return nil
	})
	workerCtx, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	workerDone := make(chan error, 1)
	go func() { workerDone <- w.Run(workerCtx) }()
	time.Sleep(300 * time.Millisecond) // let it connect and LISTEN

	client := queue.NewClient(b.pool)
	interval := time.Second / time.Duration(rate)
	begin := time.Now().Add(10 * time.Millisecond)
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		time.Sleep(time.Until(begin.Add(time.Duration(i) * interval)))
		wg.Go(func() {
			if _, err := client.Enqueue(ctx, queue.EnqueueParams{
				Kind: noopKind, Payload: fmt.Appendf(nil, "%d", i),
			}); err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	r.achieved = float64(n) / time.Since(begin).Seconds()
	select {
	case err := <-errs:
		return r, err
	default:
	}
	if err := b.waitForDone(ctx, n, time.Minute); err != nil {
		return r, err
	}
	stopWorker()
	if err := <-workerDone; err != nil {
		return r, err
	}

	rows, err := b.pool.Query(ctx, `SELECT payload::text::int, finished_at FROM jobs`)
	if err != nil {
		return r, err
	}
	defer rows.Close()
	for rows.Next() {
		var i int
		var finished time.Time
		if err := rows.Scan(&i, &finished); err != nil {
			return r, err
		}
		due := begin.Add(time.Duration(i) * interval)
		r.toStart = append(r.toStart, started[i].Sub(due).Seconds()*1000)
		// Same machine, so the database clock is this process's wall clock.
		r.toDone = append(r.toDone, finished.Sub(due).Seconds()*1000)
	}
	slices.Sort(r.toStart)
	slices.Sort(r.toDone)
	return r, rows.Err()
}
