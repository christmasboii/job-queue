// Command chaos kills and freezes real worker processes while they run jobs,
// then checks in the database that every job took effect exactly once.
//
//	-mode tx     each job's effect and its completion commit together
//	-mode naive  the effect commits first, then the job is completed (baseline)
//
// Both modes run the same work under the same faults. Naive mode is expected to
// show double effects; tx mode exits non-zero if there is even one.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/internal/proc"
	"github.com/christmasboii/job-queue/queue"
)

const (
	modeTx    = "tx"
	modeNaive = "naive"
	accounts  = 1000
	jobKind   = "transfer"
)

type config struct {
	URL         string        `json:"-"`
	Schema      string        `json:"schema"`
	Mode        string        `json:"mode"`
	Jobs        int           `json:"jobs"`
	Workers     int           `json:"workers"`
	Concurrency int           `json:"concurrency"`
	Lease       time.Duration `json:"-"`
	Load        time.Duration `json:"-"`
	KillEvery   time.Duration `json:"-"`
	StallEvery  time.Duration `json:"-"`
	Work        time.Duration `json:"-"`
	Timeout     time.Duration `json:"-"`
	Seed        uint64        `json:"seed"`
	Out         string        `json:"-"`
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == childCommand {
		if err := runChild(os.Args[2:]); err != nil {
			slog.Error("chaos worker", "error", err)
			os.Exit(1)
		}
		return
	}
	var c config
	flag.StringVar(&c.URL, "database", os.Getenv("DATABASE_URL"), "database URL (default $DATABASE_URL)")
	flag.StringVar(&c.Schema, "schema", "jq_chaos", "schema to use; DROPPED at the start")
	flag.StringVar(&c.Mode, "mode", modeTx, "tx or naive")
	flag.IntVar(&c.Jobs, "jobs", 50000, "jobs to enqueue")
	flag.IntVar(&c.Workers, "workers", 6, "worker processes")
	flag.IntVar(&c.Concurrency, "concurrency", 15, "jobs at once in each worker")
	flag.DurationVar(&c.Lease, "lease", 2*time.Second, "job lease")
	flag.DurationVar(&c.Load, "load", 50*time.Second, "spread enqueueing over this long; faults last as long as there is work")
	flag.DurationVar(&c.KillEvery, "kill-every", 1200*time.Millisecond, "mean time between SIGKILLs")
	flag.DurationVar(&c.StallEvery, "stall-every", 6*time.Second, "mean time between SIGSTOPs, each held for twice the lease")
	flag.DurationVar(&c.Work, "work", 100*time.Millisecond, "each job sleeps a random time up to this")
	flag.DurationVar(&c.Timeout, "timeout", 5*time.Minute, "give up after this long")
	flag.Uint64Var(&c.Seed, "seed", 1, "seed for payloads, victims and fault times (process timing still varies)")
	flag.StringVar(&c.Out, "out", "", "write the JSON report here as well as to stdout")
	flag.Parse()

	if err := run(c); err != nil {
		fmt.Fprintln(os.Stderr, "chaos: FAIL:", err)
		os.Exit(1)
	}
	fmt.Fprintln(os.Stderr, "chaos: ok")
}

func (c config) validate() error {
	switch {
	case c.URL == "":
		return errors.New("set DATABASE_URL or -database")
	case c.Mode != modeTx && c.Mode != modeNaive:
		return fmt.Errorf("unknown mode %q", c.Mode)
	case c.Jobs < 1 || c.Workers < 2 || c.Concurrency < 1:
		return errors.New("need at least 1 job, 2 workers and concurrency 1")
	case c.Lease <= 0 || c.Load <= 0 || c.KillEvery <= 0 || c.StallEvery <= 0 || c.Work <= 0:
		return errors.New("durations must be positive")
	}
	return nil
}

func run(c config) error {
	if err := c.validate(); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()

	if err := db.ResetSchema(ctx, c.URL, c.Schema); err != nil {
		return err
	}
	pool, err := db.Open(ctx, c.URL, c.Schema, 6)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := queue.Migrate(ctx, pool); err != nil {
		return err
	}
	if err := createTables(ctx, pool); err != nil {
		return err
	}

	start := time.Now()
	f := &fleet{cfg: c, pool: pool, rng: rand.New(rand.NewPCG(c.Seed, 1))}
	defer f.killAll()
	for range c.Workers {
		if err := f.spawn(); err != nil {
			return err
		}
	}
	sent := make(chan enqueued, 1)
	go func() { sent <- enqueueAll(ctx, pool, c) }()

	enq, err := f.causeChaos(ctx, sent)
	if err != nil {
		return err
	}
	// Late writes from thawed workers must land before the check, so the check
	// waits until every worker process has exited.
	if err := f.stopAll(ctx); err != nil {
		return err
	}
	elapsed := time.Since(start)

	res, err := verify(ctx, pool)
	if err != nil {
		return err
	}
	rep := newReport(c, enq, f, res, elapsed)
	out, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	out = append(out, '\n')
	os.Stdout.Write(out)
	if c.Out != "" {
		if err := os.WriteFile(c.Out, out, 0o644); err != nil {
			return err
		}
	}
	return rep.verdict()
}

type payload struct {
	Account int   `json:"account"`
	Amount  int64 `json:"amount"`
	WorkUS  int64 `json:"work_us"`
}

type enqueued struct {
	jobs int
	sum  int64
	err  error
}

// enqueueAll sends jobs at a steady rate, so workers and faults overlap with it.
func enqueueAll(ctx context.Context, pool *pgxpool.Pool, c config) (done enqueued) {
	client := queue.NewClient(pool)
	rng := rand.New(rand.NewPCG(c.Seed, 2))
	const batch = 20 // small, so that jobs arrive evenly and workers stay busy
	start := time.Now()
	for done.jobs < c.Jobs {
		ps := make([]queue.EnqueueParams, min(batch, c.Jobs-done.jobs))
		var sum int64
		for i := range ps {
			p := payload{
				Account: rng.IntN(accounts),
				Amount:  1 + rng.Int64N(1000),
				WorkUS:  rng.Int64N(c.Work.Microseconds() + 1),
			}
			sum += p.Amount
			body, err := json.Marshal(p)
			if err != nil {
				done.err = err
				return done
			}
			ps[i] = queue.EnqueueParams{
				Kind: jobKind, Payload: body,
				// High enough that no job can die of being unlucky with kills:
				// a dead job here would be a bug, not chance.
				MaxAttempts:    50,
				IdempotencyKey: "job-" + strconv.Itoa(done.jobs+i),
			}
		}
		if _, err := client.EnqueueBatch(ctx, ps); err != nil {
			done.err = fmt.Errorf("enqueue: %w", err)
			return done
		}
		done.jobs += len(ps)
		done.sum += sum
		due := start.Add(time.Duration(float64(c.Load) * float64(done.jobs) / float64(c.Jobs)))
		select {
		case <-time.After(time.Until(due)):
		case <-ctx.Done():
			done.err = context.Cause(ctx)
			return done
		}
	}
	return done
}

type fleet struct {
	cfg     config
	pool    *pgxpool.Pool
	rng     *rand.Rand
	workers []*member
	spawned int

	kills, killsWithJobs, jobsOrphaned    int
	stalls, stallsWithJobs, stalledAsLost int
}

type member struct {
	*proc.Child
	id      string
	thawAt  time.Time // zero unless stopped
	holding []heldJob // what it was running when stopped
}

type heldJob struct {
	id      int64
	attempt int
}

func (f *fleet) spawn() error {
	f.spawned++
	id := fmt.Sprintf("chaos-%d", f.spawned)
	// The URL goes through the environment: arguments are visible in ps.
	if err := os.Setenv("DATABASE_URL", f.cfg.URL); err != nil {
		return err
	}
	child, err := proc.Start(childCommand,
		"-id", id, "-schema", f.cfg.Schema, "-mode", f.cfg.Mode,
		"-concurrency", strconv.Itoa(f.cfg.Concurrency), "-lease", f.cfg.Lease.String())
	if err != nil {
		return err
	}
	f.workers = append(f.workers, &member{Child: child, id: id})
	return nil
}

// victim picks a random worker that is not stopped, or nil.
func (f *fleet) victim() *member {
	var up []*member
	for _, m := range f.workers {
		if m.thawAt.IsZero() {
			up = append(up, m)
		}
	}
	if len(up) == 0 {
		return nil
	}
	return up[f.rng.IntN(len(up))]
}

func (f *fleet) remove(m *member) {
	for i := range f.workers {
		if f.workers[i] == m {
			f.workers = append(f.workers[:i], f.workers[i+1:]...)
			return
		}
	}
}

// jitter returns a random duration in [d/2, 3d/2).
func (f *fleet) jitter(d time.Duration) time.Duration {
	return d/2 + time.Duration(f.rng.Int64N(int64(d)))
}

// causeChaos injects faults until every job has been enqueued and finished.
func (f *fleet) causeChaos(ctx context.Context, sent <-chan enqueued) (enqueued, error) {
	var enq enqueued
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	// Give the first workers a moment to start, so early kills are not wasted.
	begin := time.Now().Add(time.Second)
	nextKill := begin.Add(f.jitter(f.cfg.KillEvery))
	nextStall := begin.Add(f.jitter(f.cfg.StallEvery))
	nextCheck := begin
	for {
		select {
		case <-ctx.Done():
			return enq, fmt.Errorf("stopped before all jobs finished: %w", context.Cause(ctx))
		case enq = <-sent:
			if enq.err != nil {
				return enq, enq.err
			}
			sent = nil
		case <-tick.C:
		}
		now := time.Now()
		for _, m := range f.workers {
			select {
			case <-m.Done():
				return enq, fmt.Errorf("worker %s exited by itself with code %d", m.id, m.ExitCode())
			default:
			}
			if !m.thawAt.IsZero() && now.After(m.thawAt) {
				if err := f.thaw(ctx, m); err != nil {
					return enq, err
				}
			}
		}
		if now.After(nextKill) {
			nextKill = now.Add(f.jitter(f.cfg.KillEvery))
			if err := f.killOne(ctx); err != nil {
				return enq, err
			}
		}
		if now.After(nextStall) {
			nextStall = now.Add(f.jitter(f.cfg.StallEvery))
			if err := f.stallOne(ctx); err != nil {
				return enq, err
			}
		}
		if now.After(nextCheck) {
			nextCheck = now.Add(250 * time.Millisecond)
			if sent == nil {
				left, err := unfinished(ctx, f.pool)
				if err != nil {
					return enq, err
				}
				if left == 0 {
					return enq, nil
				}
			}
		}
	}
}

func (f *fleet) killOne(ctx context.Context) error {
	m := f.victim()
	if m == nil {
		return nil
	}
	m.Kill()
	f.remove(m)
	f.kills++
	// Asked after the process is gone, so these jobs really were cut off.
	held, err := f.jobsHeldBy(ctx, m.id)
	if err != nil {
		return err
	}
	if len(held) > 0 {
		f.killsWithJobs++
		f.jobsOrphaned += len(held)
	}
	return f.spawn()
}

func (f *fleet) stallOne(ctx context.Context) error {
	m := f.victim()
	if m == nil {
		return nil
	}
	if err := m.Signal(syscall.SIGSTOP); err != nil {
		return err
	}
	m.thawAt = time.Now().Add(2 * f.cfg.Lease)
	f.stalls++
	var err error
	if m.holding, err = f.jobsHeldBy(ctx, m.id); err != nil {
		return err
	}
	if len(m.holding) > 0 {
		f.stallsWithJobs++
	}
	return nil
}

// thaw resumes a stopped worker, which then carries on with jobs that other
// workers may have taken over.
func (f *fleet) thaw(ctx context.Context, m *member) error {
	for _, h := range m.holding {
		job, err := queue.NewClient(f.pool).Get(ctx, h.id)
		if err != nil {
			return err
		}
		if job.Attempt != h.attempt || job.State != queue.StateRunning {
			f.stalledAsLost++
		}
	}
	m.thawAt, m.holding = time.Time{}, nil
	return m.Signal(syscall.SIGCONT)
}

func (f *fleet) jobsHeldBy(ctx context.Context, worker string) ([]heldJob, error) {
	jobs, err := runningJobs(ctx, f.pool, worker)
	if err != nil {
		return nil, fmt.Errorf("jobs held by %s: %w", worker, err)
	}
	return jobs, nil
}

// stopAll resumes stopped workers and lets all of them drain and exit.
func (f *fleet) stopAll(ctx context.Context) error {
	for _, m := range f.workers {
		if !m.thawAt.IsZero() {
			if err := f.thaw(ctx, m); err != nil {
				return err
			}
		}
	}
	// Zombies get a moment to try their stale completions first.
	select {
	case <-time.After(500 * time.Millisecond):
	case <-ctx.Done():
	}
	for _, m := range f.workers {
		if err := m.Signal(syscall.SIGTERM); err != nil {
			return fmt.Errorf("stop %s: %w", m.id, err)
		}
	}
	deadline := time.After(15 * time.Second)
	for _, m := range f.workers {
		select {
		case <-m.Done():
			if code := m.ExitCode(); code != 0 {
				return fmt.Errorf("worker %s exited with code %d on shutdown", m.id, code)
			}
		case <-deadline:
			return fmt.Errorf("worker %s did not drain", m.id)
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
	return nil
}

func (f *fleet) killAll() {
	for _, m := range f.workers {
		m.Kill()
	}
}
