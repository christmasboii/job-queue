// Command cluster runs the queue as containers on a Docker network, breaks the
// network and the database server under it, then checks in the database that no
// acknowledged job was lost and none took effect twice.
//
//	-scenario partition  random workers are cut off from the database without a
//	                     sign (packets vanish, nothing is reset) for longer than
//	                     their lease, and then healed; others get SIGKILL
//	-scenario failover   the primary vanishes under load and its synchronous
//	                     standby is promoted; the old primary returns as standby
//	-scenario failover -async
//	                     the same with asynchronous replication: a baseline that
//	                     may lose acknowledged jobs, and reports how many
//
// It needs Docker and a Go toolchain, and must be run inside this repository.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"
	"time"
)

const (
	scenarioPartition = "partition"
	scenarioFailover  = "failover"
)

type config struct {
	Scenario    string `json:"scenario"`
	Async       bool   `json:"async_replication"`
	Jobs        int    `json:"jobs"`
	Workers     int    `json:"workers"`
	Concurrency int    `json:"concurrency"`
	Seed        uint64 `json:"seed"`

	Lease          time.Duration `json:"-"`
	Load           time.Duration `json:"-"`
	Work           time.Duration `json:"-"`
	Settle         time.Duration `json:"-"`
	CutEvery       time.Duration `json:"-"`
	CutFor         time.Duration `json:"-"`
	KillEvery      time.Duration `json:"-"`
	Lag            time.Duration `json:"-"`
	PromotionDelay time.Duration `json:"-"`

	Image string `json:"image"`
	Out   string `json:"-"`
}

func main() {
	// The same binary is also what runs inside the containers.
	if len(os.Args) > 1 {
		if role := roles[os.Args[1]]; role != nil {
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			if err := role(ctx, os.Args[2:]); err != nil {
				slog.Error(os.Args[1], "error", err)
				os.Exit(1)
			}
			return
		}
	}
	var c config
	flag.StringVar(&c.Scenario, "scenario", scenarioPartition, "partition or failover")
	flag.BoolVar(&c.Async, "async", false, "failover: replicate asynchronously (baseline)")
	flag.IntVar(&c.Jobs, "jobs", 12000, "jobs to enqueue")
	flag.IntVar(&c.Workers, "workers", 6, "worker containers")
	flag.IntVar(&c.Concurrency, "concurrency", 10, "jobs at once in each worker")
	flag.DurationVar(&c.Lease, "lease", 3*time.Second, "job lease")
	flag.DurationVar(&c.Load, "load", time.Minute, "spread enqueueing over this long")
	flag.DurationVar(&c.Work, "work", 300*time.Millisecond, "each job takes a random time up to this")
	flag.DurationVar(&c.Settle, "settle", time.Minute, "how long the jobs may take to finish after the last was enqueued")
	flag.DurationVar(&c.CutEvery, "cut-every", 5*time.Second, "partition: mean time between partitions")
	flag.DurationVar(&c.CutFor, "cut-for", 0, "partition: mean length of a partition (default 3 leases, at least 2)")
	flag.DurationVar(&c.KillEvery, "kill-every", 6*time.Second, "partition: mean time between SIGKILLs")
	flag.DurationVar(&c.Lag, "replication-lag", 50*time.Millisecond, "failover: time WAL takes from the primary to the standby")
	flag.DurationVar(&c.PromotionDelay, "promotion-delay", 3*time.Second, "failover: from the primary's death to the order to promote")
	flag.Uint64Var(&c.Seed, "seed", 1, "seed for payloads, victims and fault times (timing still varies)")
	flag.StringVar(&c.Image, "image", "postgres:16", "image for all containers")
	flag.StringVar(&c.Out, "out", "", "write the JSON report here as well as to stdout")
	flag.Parse()
	if c.CutFor == 0 {
		c.CutFor = 3 * c.Lease
	}

	if err := run(c); err != nil {
		fmt.Fprintln(os.Stderr, "cluster: FAIL:", err)
		os.Exit(1)
	}
	fmt.Fprintln(os.Stderr, "cluster: ok")
}

func (c config) validate() error {
	switch {
	case c.Scenario != scenarioPartition && c.Scenario != scenarioFailover:
		return fmt.Errorf("unknown scenario %q", c.Scenario)
	case c.Jobs < 1 || c.Workers < 3 || c.Concurrency < 1:
		return fmt.Errorf("need at least 1 job, 3 workers and concurrency 1")
	case c.Lease < time.Second || c.Load < 5*c.Lease || c.Work <= 0 || c.CutEvery <= 0 || c.KillEvery <= 0 || c.Lag < 0:
		return fmt.Errorf("need a lease of at least 1s, a load of at least 5 leases and positive durations")
	case c.CutFor < 2*c.Lease:
		return fmt.Errorf("a partition must outlast the lease: -cut-for is at least 2 leases")
	}
	return nil
}

func run(c config) (err error) {
	if err := c.validate(); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, c.Load+c.Settle+3*time.Minute)
	defer cancel()

	bin, err := buildNode(ctx)
	if err != nil {
		return err
	}
	defer os.RemoveAll(filepath.Dir(bin))
	d, err := newDocker(ctx, c.Image, bin)
	defer func() {
		if cerr := d.cleanup(); cerr != nil && err == nil {
			err = cerr
		}
	}()
	if err != nil {
		return err
	}

	cl := &cluster{cfg: c, d: d, rng: rand.New(rand.NewPCG(c.Seed, 1))}
	defer cl.close()
	rep, err := cl.run(ctx)
	if rep == nil {
		if ctx.Err() == nil {
			d.dumpLogs(os.Stderr)
		}
		return err
	}
	out, jerr := json.MarshalIndent(rep, "", "  ")
	if jerr != nil {
		return jerr
	}
	out = append(out, '\n')
	os.Stdout.Write(out)
	if c.Out != "" {
		if err := os.WriteFile(c.Out, out, 0o644); err != nil {
			return err
		}
	}
	if err == nil {
		err = rep.verdict()
	}
	if err != nil {
		d.dumpLogs(os.Stderr)
	}
	return err
}

// buildNode compiles this command for the containers. The running binary will
// not do: it may be linked to the host's libc, or be for another system.
func buildNode(ctx context.Context) (string, error) {
	dir, err := os.MkdirTemp("", "jq-cluster-")
	if err != nil {
		return "", err
	}
	bin := filepath.Join(dir, "cluster")
	cmd := exec.CommandContext(ctx, "go", "build", "-o", bin, "github.com/christmasboii/job-queue/cmd/cluster")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux")
	if out, err := cmd.CombinedOutput(); err != nil {
		os.RemoveAll(dir)
		return "", fmt.Errorf("build the node binary: %w\n%s", err, out)
	}
	// MkdirTemp makes it private, but the containers' postgres user runs it too.
	return bin, os.Chmod(dir, 0o755)
}

type cluster struct {
	cfg     config
	d       *docker
	rng     *rand.Rand
	workers []*node // alive
	started int
	db      *server // the current primary
	old     *server // the primary that was killed
	nodes   []*node // everything on the network that talks to the primary
	faults  []fault
	fo      failoverTimes
}

// fault is something done to a node, by the clock that all containers and this
// process share.
type fault struct {
	kind, node   string
	began, ended time.Time
}

const (
	faultPartition = "partition"
	faultKill      = "kill"
	faultPrimary   = "primary"
)

func (c *cluster) close() {
	for _, s := range []*server{c.db, c.old} {
		if s != nil {
			s.pool.Close()
		}
	}
}

func (c *cluster) run(ctx context.Context) (*report, error) {
	logf("starting containers, run %s", c.d.run)
	begin := time.Now()
	standby, err := c.startDatabases(ctx)
	if err != nil {
		return nil, err
	}
	url := databaseURL(c.db, standby)
	for range c.cfg.Workers {
		if err := c.startWorker(ctx, url); err != nil {
			return nil, err
		}
	}
	producer, err := c.d.start(ctx, "producer", nil, []string{"DATABASE_URL=" + url},
		"producer", "-jobs", fmt.Sprint(c.cfg.Jobs), "-load", c.cfg.Load.String(),
		"-work", c.cfg.Work.String(), "-seed", fmt.Sprint(c.cfg.Seed))
	if err != nil {
		return nil, err
	}
	c.nodes = append(c.nodes, producer)
	logf("load running after %.1fs", time.Since(begin).Seconds())

	loadStart := time.Now()
	if c.cfg.Scenario == scenarioPartition {
		err = c.partitions(ctx, url, loadStart)
	} else {
		err = c.failover(ctx, standby, producer, loadStart)
	}
	if err != nil {
		return nil, err
	}
	// A run that never finishes is a result too, so it is checked all the same.
	unfinished := c.settle(ctx, producer, loadStart.Add(c.cfg.Load+c.cfg.Settle))
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	elapsed := time.Since(loadStart)
	stopErr := c.stopWorkers(ctx)
	rep, err := c.check(ctx, producer, elapsed)
	if err != nil {
		return nil, err
	}
	for _, err := range []error{unfinished, stopErr} {
		if err != nil {
			rep.Violations = append(rep.Violations, err.Error())
		}
	}
	return rep, nil
}

func (c *cluster) startWorker(ctx context.Context, url string) error {
	c.started++
	n, err := c.d.start(ctx, fmt.Sprintf("w%d", c.started), nil, []string{"DATABASE_URL=" + url},
		"worker", "-concurrency", fmt.Sprint(c.cfg.Concurrency), "-lease", c.cfg.Lease.String())
	if err != nil {
		return err
	}
	c.workers = append(c.workers, n)
	c.nodes = append(c.nodes, n)
	return nil
}

func (c *cluster) forget(n *node) {
	same := func(m *node) bool { return m == n }
	c.workers = slices.DeleteFunc(c.workers, same)
	c.nodes = slices.DeleteFunc(c.nodes, same)
}

// settle waits until the producer has been told that every job is stored, and
// every stored job is finished.
func (c *cluster) settle(ctx context.Context, producer *node, deadline time.Time) error {
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for sending := true; ; {
		if sending {
			running, code, err := c.d.state(ctx, producer)
			if err == nil && !running {
				if code != 0 {
					return fmt.Errorf("the producer exited with code %d", code)
				}
				sending = false
			}
		}
		if !sending {
			var left int
			err := c.db.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE state IN ('available', 'running')`).Scan(&left)
			if err == nil && left == 0 {
				return nil
			}
		}
		if !sleep(ctx, 250*time.Millisecond) {
			return fmt.Errorf("the jobs were not finished %v after the load ended", c.cfg.Settle)
		}
	}
}

// stopWorkers stops all workers gracefully, so that no late write can land
// after the check.
func (c *cluster) stopWorkers(ctx context.Context) error {
	if err := c.d.stop(ctx, 30*time.Second, c.workers...); err != nil {
		return err
	}
	for _, w := range c.workers {
		if _, code, err := c.d.state(ctx, w); err != nil {
			return err
		} else if code != 0 {
			return fmt.Errorf("worker %s exited with code %d", w.name, code)
		}
	}
	return nil
}

// jitter returns a random duration in [d/2, 3d/2).
func (c *cluster) jitter(d time.Duration) time.Duration {
	return d/2 + time.Duration(c.rng.Int64N(int64(d)))
}

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, time.Now().Format("15:04:05.000 ")+format+"\n", args...)
}

// sleep reports false if ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-ctx.Done():
		return false
	}
}
