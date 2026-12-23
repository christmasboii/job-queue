package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/christmasboii/job-queue/internal/ledger"
)

// seconds summarises measured times.
type seconds struct {
	Count  int      `json:"count"`
	Min    *float64 `json:"min"`
	Median *float64 `json:"median"`
	Max    *float64 `json:"max"`
}

type report struct {
	Config         config            `json:"config"`
	Durations      map[string]string `json:"durations"`
	Notes          []string          `json:"notes"`
	Date           time.Time         `json:"date"`
	ElapsedSeconds float64           `json:"elapsed_seconds"`

	Acknowledged     int   `json:"acknowledged"` // jobs Enqueue said are stored
	AcknowledgedSum  int64 `json:"acknowledged_sum"`
	AcknowledgedLost int   `json:"acknowledged_jobs_lost"`
	lostSum          int64

	Partition *partitionResult `json:"partition,omitempty"`
	Failover  *failoverResult  `json:"failover,omitempty"`

	WorkersStuck []string      `json:"workers_that_did_not_come_back"`
	Result       ledger.Result `json:"result"`
	Violations   []string      `json:"violations"` // broken guarantees
	Vacuous      []string      `json:"vacuous"`    // faults that did not happen, so the run proves less
}

type partitionResult struct {
	Partitions        int     `json:"partitions"`
	WithTakeover      int     `json:"partitions_with_takeover"`
	Kills             int     `json:"kills"`
	KillsWithTakeover int     `json:"kills_with_takeover"`
	StaleTxRefused    int     `json:"stale_transactions_refused_after_heal"`
	JobsTakenFromCut  seconds `json:"seconds_from_partition_to_takeover"`
	JobsTakenFromDead seconds `json:"seconds_from_kill_to_takeover"`
	HealToFirstClaim  seconds `json:"seconds_from_heal_to_first_claim"`
}

type failoverResult struct {
	RunningAtDeath  int     `json:"jobs_running_when_primary_died"`
	AckedBefore     int     `json:"jobs_acknowledged_in_the_second_before"`
	PromotionDelay  float64 `json:"seconds_from_death_to_promotion_order"` // chosen, not measured
	Promoted        float64 `json:"seconds_from_death_to_promoted"`
	FirstCompletion float64 `json:"seconds_from_death_to_first_completion"`
	FirstAck        float64 `json:"seconds_from_death_to_first_acknowledged_enqueue"`
	BacklogCleared  float64 `json:"seconds_from_death_to_last_job_that_waited_over_2s"`
	WorkersBack     seconds `json:"seconds_from_promotion_to_first_claim_of_each_worker"`
	CommitsRepeated int     `json:"transactions_repeated_after_a_lost_answer"`
	OldRejoined     float64 `json:"seconds_from_death_to_old_primary_back_as_standby"`
	OldReadOnly     bool    `json:"old_primary_refused_writes"`
	OldSame         bool    `json:"old_primary_identical_at_the_end"`
}

func (c *cluster) check(ctx context.Context, producer *node, elapsed time.Duration) (*report, error) {
	if err := c.loadRecords(ctx, producer); err != nil {
		return nil, err
	}
	rep := &report{Config: c.cfg, Date: time.Now().UTC().Truncate(time.Second), ElapsedSeconds: elapsed.Seconds(),
		Violations: []string{}, Vacuous: []string{}, Notes: []string{
			"All containers share one machine and its clock; the network between them is a Docker bridge.",
		}}
	rep.Durations = map[string]string{"lease": c.cfg.Lease.String(), "load": c.cfg.Load.String(), "work_per_job": "0 to " + c.cfg.Work.String()}
	var err error
	if rep.Result, err = ledger.Verify(ctx, c.db.pool); err != nil {
		return nil, err
	}
	if err := c.db.pool.QueryRow(ctx, `
		SELECT count(*), coalesce(sum(a.amount), 0)::bigint, count(*) FILTER (WHERE j.id IS NULL),
			coalesce(sum(a.amount) FILTER (WHERE j.id IS NULL), 0)::bigint
		FROM acked a LEFT JOIN jobs j ON j.id = a.id AND j.idempotency_key = a.key
			AND (j.payload->>'account')::int = a.account AND (j.payload->>'amount')::bigint = a.amount`).
		Scan(&rep.Acknowledged, &rep.AcknowledgedSum, &rep.AcknowledgedLost, &rep.lostSum); err != nil {
		return nil, err
	}
	if c.cfg.Scenario == scenarioPartition {
		rep.Durations["mean_between_partitions"], rep.Durations["mean_between_kills"] = c.cfg.CutEvery.String(), c.cfg.KillEvery.String()
		rep.Durations["mean_partition"] = c.cfg.CutFor.String()
		err = c.checkPartitions(ctx, rep)
	} else {
		rep.Durations["replication_lag"], rep.Durations["promotion_delay"] = c.cfg.Lag.String(), c.cfg.PromotionDelay.String()
		rep.Notes = append(rep.Notes,
			"The primary's packets were dropped before its SIGKILL, so nobody was told of its death.",
			"WAL travels to the standby through a relay in the primary's container that holds it for replication_lag. What it holds is lost with the primary. The lag was chosen, not observed.")
		err = c.checkFailover(ctx, rep)
	}
	if err != nil {
		return nil, err
	}
	rep.judge()
	return rep, nil
}

// loadRecords puts what the producer and this process know into the database,
// where the verdict is made.
func (c *cluster) loadRecords(ctx context.Context, producer *node) error {
	out, err := c.d.cmd(ctx, "logs", producer.container)
	if err != nil {
		return err
	}
	var acks [][]any
	for line := range strings.Lines(out) {
		var a ack
		if err := json.Unmarshal([]byte(line), &a); err != nil {
			return fmt.Errorf("producer wrote %q: %w", line, err)
		}
		acks = append(acks, []any{a.ID, a.Key, a.Account, a.Amount, a.At})
	}
	if _, err := c.db.pool.CopyFrom(ctx, pgx.Identifier{"acked"}, []string{"id", "key", "account", "amount", "at"}, pgx.CopyFromRows(acks)); err != nil {
		return err
	}
	for _, f := range c.faults {
		var ended *time.Time
		if !f.ended.IsZero() {
			ended = &f.ended
		}
		if _, err := c.db.pool.Exec(ctx, `INSERT INTO faults VALUES ($1, $2, $3, $4)`, f.kind, f.node, f.began, ended); err != nil {
			return err
		}
	}
	return nil
}

// takenSQL finds the jobs that a worker held when the fault hit it, and that
// went to another worker while the fault lasted.
const takenSQL = `
WITH taken AS (
	SELECT f.kind, f.node, f.began, f.ended, held.job_id, held.attempt, next.at AS taken_at
	FROM faults f
	JOIN claims held ON held.worker = f.node AND held.at < f.began
	JOIN claims next ON next.job_id = held.job_id AND next.attempt = held.attempt + 1
		AND next.worker <> f.node AND next.at > f.began AND next.at < coalesce(f.ended, 'infinity')
) `

func (c *cluster) checkPartitions(ctx context.Context, rep *report) error {
	p := &partitionResult{}
	rep.Partition = p
	if err := c.db.pool.QueryRow(ctx, takenSQL+`SELECT
			(SELECT count(*) FROM faults WHERE kind = 'partition'),
			(SELECT count(DISTINCT (node, began)) FROM taken WHERE kind = 'partition'),
			(SELECT count(*) FROM faults WHERE kind = 'kill'),
			(SELECT count(DISTINCT (node, began)) FROM taken WHERE kind = 'kill'),
			(SELECT count(*) FROM fenced x WHERE x.how = 'complete_tx' AND EXISTS (SELECT FROM taken t
				WHERE t.kind = 'partition' AND t.node = x.worker AND t.job_id = x.job_id AND t.attempt = x.attempt AND x.at > t.ended))`).
		Scan(&p.Partitions, &p.WithTakeover, &p.Kills, &p.KillsWithTakeover, &p.StaleTxRefused); err != nil {
		return err
	}
	for _, m := range []struct {
		into *seconds
		sql  string
	}{
		{&p.JobsTakenFromCut, takenSQL + `, s AS (SELECT taken_at - began AS d FROM taken WHERE kind = 'partition')`},
		{&p.JobsTakenFromDead, takenSQL + `, s AS (SELECT taken_at - began AS d FROM taken WHERE kind = 'kill')`},
		{&p.HealToFirstClaim, `WITH s AS (SELECT min(c.at) - f.ended AS d FROM faults f
			JOIN claims c ON c.worker = f.node AND c.at > f.ended WHERE f.kind = 'partition' GROUP BY f.node, f.began, f.ended)`},
	} {
		if err := c.summarize(ctx, m.into, m.sql); err != nil {
			return err
		}
	}
	var err error
	rep.WorkersStuck, err = c.names(ctx, `SELECT f.node FROM faults f WHERE f.kind = 'partition'
		AND NOT EXISTS (SELECT FROM faults k WHERE k.kind = 'kill' AND k.node = f.node)
		AND NOT EXISTS (SELECT FROM claims c WHERE c.worker = f.node AND c.at > f.ended)`)
	return err
}

func (c *cluster) checkFailover(ctx context.Context, rep *report) (err error) {
	f := &failoverResult{RunningAtDeath: c.fo.runningAtDeath, OldReadOnly: c.fo.refusedWrites,
		PromotionDelay: c.fo.orderedUp.Sub(c.fo.died).Seconds(), Promoted: c.fo.promoted.Sub(c.fo.died).Seconds(),
		OldRejoined: c.fo.rejoined.Sub(c.fo.died).Seconds()}
	rep.Failover = f
	if err := c.db.pool.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM acked WHERE at BETWEEN $1::timestamptz - interval '1 second' AND $1),
			coalesce((SELECT extract(epoch FROM min(at) - $1)::float8 FROM effects WHERE at > $1), 0),
			coalesce((SELECT extract(epoch FROM min(at) - $1)::float8 FROM acked WHERE at > $2), 0),
			coalesce((SELECT extract(epoch FROM max(finished_at) - $1)::float8 FROM jobs
				WHERE finished_at > $1 AND finished_at - created_at > interval '2 seconds'), 0),
			(SELECT count(*) FROM fenced x JOIN effects e USING (job_id, attempt) WHERE x.how = 'complete_tx')`, c.fo.died, c.fo.orderedUp).
		Scan(&f.AckedBefore, &f.FirstCompletion, &f.FirstAck, &f.BacklogCleared, &f.CommitsRepeated); err != nil {
		return err
	}
	if err := c.summarize(ctx, &f.WorkersBack, `WITH s AS (SELECT min(at) - $1 AS d FROM claims WHERE at > $1 GROUP BY worker)`, c.fo.promoted); err != nil {
		return err
	}
	if rep.WorkersStuck, err = c.names(ctx, `SELECT worker FROM claims GROUP BY worker HAVING max(at) < $1`, c.fo.promoted); err != nil {
		return err
	}
	f.OldSame, err = c.sameAsPrimary(ctx)
	return err
}

// summarize runs with, which defines s(d) with an interval in each row.
func (c *cluster) summarize(ctx context.Context, s *seconds, with string, args ...any) error {
	return c.db.pool.QueryRow(ctx, with+` SELECT count(*), extract(epoch FROM min(d))::float8,
		(extract(epoch FROM percentile_cont(0.5) WITHIN GROUP (ORDER BY d)))::float8, extract(epoch FROM max(d))::float8 FROM s`, args...).
		Scan(&s.Count, &s.Min, &s.Median, &s.Max)
}

func (c *cluster) names(ctx context.Context, sql string, args ...any) ([]string, error) {
	rows, err := c.db.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if names == nil {
		names = []string{}
	}
	return names, err
}

// maxRecovery is above what a slow CI machine needs, and below the 10 s it took
// when waits on a vanished server had no deadline.
const maxRecovery = 8 * time.Second

// judge fills Violations and Vacuous. Losing acknowledged jobs is what
// asynchronous replication is allowed to do, so there it is reported and not
// held against the run. Everything else is checked for the jobs that remain.
func (r *report) judge() {
	lost := r.AcknowledgedLost
	r.Violations = append(r.Violations,
		r.Result.Violations(r.Config.Jobs-lost, r.Acknowledged-lost, r.AcknowledgedSum-r.lostSum)...)
	add := func(list *[]string, bad bool, format string, args ...any) {
		if bad {
			*list = append(*list, fmt.Sprintf(format, args...))
		}
	}
	add(&r.Violations, lost > 0 && !r.Config.Async, "%d acknowledged jobs were lost", lost)
	add(&r.Violations, len(r.WorkersStuck) > 0, "workers did not come back: %v", r.WorkersStuck)
	if p := r.Partition; p != nil {
		add(&r.Vacuous, p.WithTakeover == 0, "no partition made another worker take over a job")
		add(&r.Vacuous, p.StaleTxRefused == 0, "no healed worker tried to complete a job it had lost")
		add(&r.Vacuous, p.KillsWithTakeover == 0, "no kill hit a running job")
	}
	if f := r.Failover; f != nil {
		if back := f.WorkersBack.Max; back != nil { // nil: none came back, which is reported above
			add(&r.Violations, *back > maxRecovery.Seconds(), "a worker needed %.1f s after the promotion to claim again, the limit is %v", *back, maxRecovery)
		}
		add(&r.Violations, !f.OldReadOnly, "the old primary accepted a write after it came back")
		add(&r.Violations, !f.OldSame, "the old primary differs from the new one after coming back")
		add(&r.Vacuous, f.RunningAtDeath == 0 || f.AckedBefore == 0, "the primary was not under load when it died (%d jobs running, %d acknowledged in the second before)",
			f.RunningAtDeath, f.AckedBefore)
		add(&r.Vacuous, f.FirstCompletion == 0, "no job was completed on the new primary")
	}
}

func (r *report) verdict() error {
	if len(r.Violations) > 0 {
		return fmt.Errorf("%v", r.Violations)
	}
	if len(r.Vacuous) > 0 {
		return fmt.Errorf("the run proves nothing: %v", r.Vacuous)
	}
	return nil
}
