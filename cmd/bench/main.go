// Command bench measures the queue on one machine: enqueue rate, drain rate,
// latency at fixed arrival rates, and claiming with and without SKIP LOCKED.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/internal/stats"
	"github.com/christmasboii/job-queue/queue"
)

type bench struct {
	url, schema string
	repeats     int
	window      time.Duration // length of each enqueue, latency and claim run
	drainJobs   int
	pool        *pgxpool.Pool
}

type section struct {
	name string
	run  func(*bench, context.Context) (any, error)
}

var sections = []section{
	{"enqueue", (*bench).enqueue},
	{"drain", (*bench).drain},
	{"latency", (*bench).latency},
	{"claim", (*bench).claim},
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == childCommand {
		if err := runChild(os.Args[2:]); err != nil {
			slog.Error("bench worker", "error", err)
			os.Exit(1)
		}
		return
	}
	var b bench
	var names []string
	for _, s := range sections {
		names = append(names, s.name)
	}
	flag.StringVar(&b.url, "database", os.Getenv("DATABASE_URL"), "database URL (default $DATABASE_URL)")
	flag.StringVar(&b.schema, "schema", "jq_bench", "schema to use; DROPPED at the start and the end")
	flag.IntVar(&b.repeats, "repeats", 3, "runs of each measurement")
	flag.DurationVar(&b.window, "window", 3*time.Second, "length of each timed run")
	flag.IntVar(&b.drainJobs, "drain-jobs", 20000, "backlog for the fastest drain runs; slower ones get a share of it")
	chosen := flag.String("sections", strings.Join(names, ","), "comma separated sections to run")
	out := flag.String("out", "", "write the JSON report here as well as to stdout")
	flag.Parse()
	if err := b.main(strings.Split(*chosen, ","), names, *out); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func (b *bench) main(chosen, known []string, out string) error {
	if b.url == "" {
		return errors.New("set DATABASE_URL or -database")
	}
	if b.repeats < 1 || b.window <= 0 || b.drainJobs < 1 {
		return errors.New("repeats, window and drain-jobs must be positive")
	}
	for _, name := range chosen {
		if !slices.Contains(known, name) {
			return fmt.Errorf("unknown section %q", name)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := db.ResetSchema(ctx, b.url, b.schema); err != nil {
		return err
	}
	defer db.DropSchema(context.WithoutCancel(ctx), b.url, b.schema)
	var err error
	if b.pool, err = db.Open(ctx, b.url, b.schema, 40); err != nil {
		return err
	}
	defer b.pool.Close()
	if err := queue.Migrate(ctx, b.pool); err != nil {
		return err
	}

	start := time.Now()
	env, err := environment(ctx, b.pool)
	if err != nil {
		return err
	}
	results := map[string]any{}
	for _, s := range sections {
		if !slices.Contains(chosen, s.name) {
			continue
		}
		fmt.Fprintln(os.Stderr, "bench:", s.name)
		if results[s.name], err = s.run(b, ctx); err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
	}
	report, err := json.MarshalIndent(map[string]any{
		"environment": env, "repeats": b.repeats, "window_seconds": b.window.Seconds(),
		"elapsed_seconds": time.Since(start).Seconds(), "results": results,
	}, "", "  ")
	if err != nil {
		return err
	}
	report = append(report, '\n')
	os.Stdout.Write(report)
	if out != "" {
		return os.WriteFile(out, report, 0o644)
	}
	return nil
}

// repeat measures one thing several times.
func (b *bench) repeat(once func() (float64, error)) (stats.Spread, error) {
	var runs []float64
	for range b.repeats {
		v, err := once()
		if err != nil {
			return stats.Spread{}, err
		}
		runs = append(runs, v)
	}
	return stats.Summarize(runs), nil
}

// clear empties the jobs table, so that every run starts from the same state.
func (b *bench) clear(ctx context.Context) error {
	_, err := b.pool.Exec(ctx, `TRUNCATE jobs`)
	return err
}

// preload stores n due jobs and refreshes the planner's statistics.
func (b *bench) preload(ctx context.Context, n int) error {
	if err := b.clear(ctx); err != nil {
		return err
	}
	client := queue.NewClient(b.pool)
	for sent := 0; sent < n; {
		ps := make([]queue.EnqueueParams, min(1000, n-sent))
		for i := range ps {
			ps[i].Kind = noopKind
		}
		if _, err := client.EnqueueBatch(ctx, ps); err != nil {
			return err
		}
		sent += len(ps)
	}
	_, err := b.pool.Exec(ctx, `VACUUM (ANALYZE) jobs`)
	return err
}

func environment(ctx context.Context, pool *pgxpool.Pool) (map[string]any, error) {
	settings := map[string]string{}
	for _, name := range []string{"fsync", "synchronous_commit", "full_page_writes", "shared_buffers", "max_connections",
		"wal_buffers", "max_wal_size", "effective_cache_size", "autovacuum"} {
		var v string
		if err := pool.QueryRow(ctx, `SELECT current_setting($1)`, name).Scan(&v); err != nil {
			return nil, err
		}
		settings[name] = v
	}
	if settings["fsync"] != "on" || settings["synchronous_commit"] != "on" {
		return nil, errors.New("fsync and synchronous_commit must be on: without them the numbers mean nothing")
	}
	var version string
	if err := pool.QueryRow(ctx, `SELECT version()`).Scan(&version); err != nil {
		return nil, err
	}
	load, _ := os.ReadFile("/proc/loadavg")
	return map[string]any{
		"date":                  time.Now().UTC().Format(time.RFC3339),
		"postgres":              version,
		"postgres_settings":     settings,
		"cpu":                   cpuModel(),
		"cores":                 runtime.NumCPU(),
		"go":                    runtime.Version(),
		"os":                    runtime.GOOS + "/" + runtime.GOARCH,
		"load_average_at_start": strings.TrimSpace(string(load)),
		"note":                  "The benchmark client, the workers and Postgres share this one machine and compete for its cores.",
	}, nil
}

func cpuModel() string {
	f, err := os.Open("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	defer f.Close()
	for sc := bufio.NewScanner(f); sc.Scan(); {
		if name, value, ok := strings.Cut(sc.Text(), ":"); ok && strings.TrimSpace(name) == "model name" {
			return strings.TrimSpace(value)
		}
	}
	return "unknown"
}
