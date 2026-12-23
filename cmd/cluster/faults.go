package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// partitions cuts workers off from the database and heals them, and kills
// others, until shortly before the load ends.
func (c *cluster) partitions(ctx context.Context, url string, start time.Time) error {
	type cutWorker struct {
		*node
		fault int
		until time.Time
	}
	var cuts []cutWorker
	// The last ones heal while there is still work to come back to.
	quiet := start.Add(c.cfg.Load - c.cfg.CutFor*3/2 - 5*time.Second)
	nextCut := time.Now().Add(c.jitter(c.cfg.CutEvery))
	nextKill := time.Now().Add(c.jitter(c.cfg.KillEvery))
	for time.Now().Before(quiet) || len(cuts) > 0 {
		if !sleep(ctx, 20*time.Millisecond) {
			return context.Cause(ctx)
		}
		now := time.Now()
		for i, w := range cuts {
			if now.Before(w.until) {
				continue
			}
			c.faults[w.fault].ended = time.Now()
			if err := c.setPartition(ctx, w.node, false); err != nil {
				return err
			}
			logf("healed %s", w.name)
			cuts = append(cuts[:i], cuts[i+1:]...)
			break
		}
		if now.After(quiet) {
			continue
		}
		healthy := func() *node { // or nil, so that at least half of the workers can work
			var up []*node
			for _, w := range c.workers {
				isCut := false
				for _, cut := range cuts {
					isCut = isCut || cut.node == w
				}
				if !isCut {
					up = append(up, w)
				}
			}
			if len(up) <= c.cfg.Workers/2 {
				return nil
			}
			return up[c.rng.IntN(len(up))]
		}
		if now.After(nextCut) {
			nextCut = now.Add(c.jitter(c.cfg.CutEvery))
			if w := healthy(); w != nil {
				if err := c.setPartition(ctx, w, true); err != nil {
					return err
				}
				c.faults = append(c.faults, fault{kind: faultPartition, node: w.name, began: time.Now()})
				length := max(2*c.cfg.Lease, c.jitter(c.cfg.CutFor))
				cuts = append(cuts, cutWorker{w, len(c.faults) - 1, time.Now().Add(length)})
				logf("cut off %s for %.1fs", w.name, length.Seconds())
			}
		}
		if now.After(nextKill) {
			nextKill = now.Add(c.jitter(c.cfg.KillEvery))
			if w := healthy(); w != nil {
				if err := c.d.kill(ctx, w); err != nil {
					return err
				}
				c.faults = append(c.faults, fault{kind: faultKill, node: w.name, began: time.Now()})
				c.forget(w)
				logf("killed %s", w.name)
				if err := c.startWorker(ctx, url); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// setPartition drops everything between w and the database, in both directions.
func (c *cluster) setPartition(ctx context.Context, w *node, cut bool) error {
	command := "heal"
	if cut {
		command = "cut"
	}
	var errs [2]error
	var wg sync.WaitGroup
	wg.Go(func() { errs[0] = c.d.exec(ctx, w, command, c.db.ip) })
	wg.Go(func() { errs[1] = c.d.exec(ctx, c.db.node, command, w.ip) })
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return fmt.Errorf("%s %s: %w", command, w.name, err)
		}
	}
	return nil
}

// failoverTimes are by this process's clock, which containers share.
type failoverTimes struct {
	runningAtDeath              int // jobs in a handler
	died, orderedUp, promoted   time.Time
	rejoined                    time.Time
	refusedWrites, sameAtTheEnd bool
}

func (c *cluster) failover(ctx context.Context, standby *server, producer *node, start time.Time) error {
	killAt := start.Add(time.Duration(float64(c.cfg.Load) * (0.35 + 0.15*c.rng.Float64())))
	if !sleep(ctx, time.Until(killAt)) {
		return context.Cause(ctx)
	}
	primary := c.db
	if err := primary.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE state = 'running'`).Scan(&c.fo.runningAtDeath); err != nil {
		return err
	}
	// As when a machine loses power: its peers hear nothing. A plain SIGKILL
	// would let the kernel close every connection, which is the easy case.
	peers := []string{"cut", standby.ip}
	for _, n := range c.nodes {
		peers = append(peers, n.ip)
	}
	if err := c.d.exec(ctx, primary.node, peers...); err != nil {
		return err
	}
	c.fo.died = time.Now()
	c.faults = append(c.faults, fault{kind: faultPrimary, node: primary.name, began: c.fo.died})
	if err := c.d.kill(ctx, primary.node); err != nil {
		return err
	}
	c.old = primary
	// Only a primary that is known to be dead may be replaced.
	if running, _, err := c.d.state(ctx, primary.node); err != nil || running {
		return fmt.Errorf("the primary is still running (%w)", err)
	}
	logf("primary dead, %d jobs were running", c.fo.runningAtDeath)

	if !sleep(ctx, time.Until(c.fo.died.Add(c.cfg.PromotionDelay))) {
		return context.Cause(ctx)
	}
	c.fo.orderedUp = time.Now()
	var ok bool
	if err := standby.pool.QueryRow(ctx, `SELECT pg_promote(true, 60)`).Scan(&ok); err != nil || !ok {
		return fmt.Errorf("the standby was not promoted (%w)", err)
	}
	c.fo.promoted = time.Now()
	c.db = standby
	logf("standby promoted in %.2fs", c.fo.promoted.Sub(c.fo.orderedUp).Seconds())

	if !sleep(ctx, 8*time.Second) {
		return context.Cause(ctx)
	}
	if err := c.rejoin(ctx); err != nil {
		return fmt.Errorf("bring the old primary back as a standby: %w", err)
	}
	c.fo.rejoined = time.Now()
	var err error
	c.fo.refusedWrites, err = c.refusesWrites(ctx)
	logf("old primary is back as a standby")
	return err
}
