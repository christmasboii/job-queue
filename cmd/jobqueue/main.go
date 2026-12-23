// Command jobqueue runs the queue's API server, its workers and its migrations.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/christmasboii/job-queue/internal/api"
	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/internal/metrics"
	"github.com/christmasboii/job-queue/queue"
)

const usage = `usage: jobqueue <command> [flags]

commands:
  migrate   create or update the database tables
  serve     run the HTTP API
  worker    run jobs

DATABASE_URL names the database. API_TOKEN, if set, protects the API.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// After the first signal, restore the default so that a second one ends a
	// drain that is taking too long.
	context.AfterFunc(ctx, stop)

	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch cmd, args := os.Args[1], os.Args[2:]; cmd {
	case "migrate":
		err = migrate(ctx, args)
	case "serve":
		err = serve(ctx, args)
	case "worker":
		err = work(ctx, args)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n%s", cmd, usage)
		os.Exit(2)
	}
	if err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
}

func databaseURL() (string, error) {
	if url := os.Getenv("DATABASE_URL"); url != "" {
		return url, nil
	}
	return "", errors.New("DATABASE_URL is not set")
}

func migrate(ctx context.Context, args []string) error {
	flag.NewFlagSet("migrate", flag.ExitOnError).Parse(args)
	url, err := databaseURL()
	if err != nil {
		return err
	}
	pool, err := db.Open(ctx, url, "", 0)
	if err != nil {
		return err
	}
	defer pool.Close()
	return queue.Migrate(ctx, pool)
}

func serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:8080", "listen address")
	conns := fs.Int("db-conns", 10, "most database connections")
	fs.Parse(args)
	url, err := databaseURL()
	if err != nil {
		return err
	}
	pool, err := db.Open(ctx, url, "", *conns)
	if err != nil {
		return err
	}
	defer pool.Close()
	token := os.Getenv("API_TOKEN")
	if token == "" {
		slog.Warn("API_TOKEN is not set: anyone who can reach this address can use the API")
	}
	return listen(ctx, *addr, api.New(pool, token))
}

// listen serves until ctx ends, then lets requests in progress finish.
func listen(ctx context.Context, addr string, h http.Handler) error {
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    64 << 10,
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	slog.Info("listening", "addr", ln.Addr().String())
	failed := make(chan error, 1)
	go func() { failed <- srv.Serve(ln) }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	slog.Info("shutting down")
	drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	return srv.Shutdown(drain)
}

func work(ctx context.Context, args []string) (err error) {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	queues := fs.String("queues", queue.DefaultQueue, "comma separated queues")
	concurrency := fs.Int("concurrency", 10, "jobs to run at once")
	lease := fs.Duration("lease", 30*time.Second, "how long a silent worker keeps its jobs")
	drain := fs.Duration("drain", 20*time.Second, "how long to wait for running jobs on shutdown")
	pruneAfter := fs.Duration("prune-after", 0, "delete completed and cancelled jobs this long after they finished (0: never)")
	metricsAddr := fs.String("metrics-addr", "", "serve /metrics and /healthz here (empty: off)")
	fs.Parse(args)
	if *pruneAfter < 0 {
		return errors.New("-prune-after must not be negative")
	}
	url, err := databaseURL()
	if err != nil {
		return err
	}
	pool, err := db.Open(ctx, url, "", 0)
	if err != nil {
		return err
	}
	defer pool.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	w := queue.NewWorker(pool, queue.WorkerConfig{
		Queues:       splitList(*queues),
		Concurrency:  *concurrency,
		Lease:        *lease,
		DrainTimeout: *drain,
		Metrics:      metrics.NewWorker(reg),
	})
	for kind, h := range demoHandlers {
		w.Handle(kind, h)
	}

	if *metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
		mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
		// Outlives ctx, so that the drain can still be observed.
		metricsCtx, stopMetrics := context.WithCancel(context.WithoutCancel(ctx))
		result := make(chan error, 1)
		go func() {
			err := listen(metricsCtx, *metricsAddr, mux)
			cancel() // a worker that cannot be observed should not run on quietly
			result <- err
		}()
		defer func() {
			stopMetrics()
			if merr := <-result; merr != nil && err == nil {
				err = fmt.Errorf("metrics server: %w", merr)
			}
		}()
	}

	if *pruneAfter > 0 {
		var pruner sync.WaitGroup
		pruner.Go(func() { prune(ctx, queue.NewClient(pool).Prune, *pruneAfter) })
		defer func() {
			cancel()
			pruner.Wait()
		}()
	}

	slog.Info("worker started", "queues", *queues, "concurrency", *concurrency, "lease", *lease)
	if err := w.Run(ctx); err != nil {
		return err
	}
	slog.Info("worker stopped")
	return nil
}

const pruneBatch = 1000

// prune calls del, which is Client.Prune, until ctx ends. Each batch is a
// transaction of its own, so a large backlog holds no locks for long, and any
// number of workers can do this at once.
func prune(ctx context.Context, del func(context.Context, time.Duration, int) (int64, error), olderThan time.Duration) {
	// Often enough that jobs are not kept much longer than asked for, but each
	// round reads the whole table when there is little to delete.
	interval := min(max(olderThan/10, time.Second), time.Minute)
	for ctx.Err() == nil {
		var total int64
		for {
			n, err := del(ctx, olderThan, pruneBatch)
			total += n
			if err != nil && ctx.Err() == nil {
				slog.Warn("prune", "error", err)
			}
			if err != nil || n < pruneBatch {
				break
			}
		}
		if total > 0 {
			slog.Info("pruned finished jobs", "count", total)
		}
		select {
		case <-ctx.Done():
		case <-time.After(interval):
		}
	}
}

func splitList(s string) []string {
	var out []string
	for item := range strings.SplitSeq(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

var demoHandlers = map[string]queue.Handler{
	"noop": func(context.Context, *queue.Job) error { return nil },

	// {"ms": 250}
	"sleep": func(ctx context.Context, job *queue.Job) error {
		var p struct {
			MS int64 `json:"ms"`
		}
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return queue.Permanent(err)
		}
		select {
		case <-time.After(time.Duration(p.MS) * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	},

	// {"message": "why", "permanent": true}
	"fail": func(_ context.Context, job *queue.Job) error {
		p := struct {
			Message   string `json:"message"`
			Permanent bool   `json:"permanent"`
		}{Message: "failed on request"}
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return queue.Permanent(err)
		}
		err := errors.New(p.Message)
		if p.Permanent {
			return queue.Permanent(err)
		}
		return err
	},
}
