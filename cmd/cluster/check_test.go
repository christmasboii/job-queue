package main

import (
	"testing"

	"github.com/christmasboii/job-queue/internal/ledger"
)

func TestVerdict(t *testing.T) {
	partition := func(change func(*report)) *report {
		r := &report{Config: config{Jobs: 10}, Acknowledged: 10, AcknowledgedSum: 55,
			Partition: &partitionResult{WithTakeover: 1, KillsWithTakeover: 1, StaleTxRefused: 1},
			Result:    ledger.Result{JobsInDatabase: 10, Completed: 10, EffectRows: 10, ExpectedBalance: 55, ActualBalance: 55}}
		change(r)
		return r
	}
	failover := func(change func(*report)) *report {
		return partition(func(r *report) {
			r.Partition = nil
			r.Failover = &failoverResult{RunningAtDeath: 1, AckedBefore: 1, FirstCompletion: 1, OldReadOnly: true, OldSame: true}
			change(r)
		})
	}
	loseOne := func(r *report) {
		r.AcknowledgedLost, r.lostSum = 1, 5
		r.Result.JobsInDatabase, r.Result.Completed, r.Result.ExpectedBalance, r.Result.ActualBalance = 9, 9, 50, 50
	}
	none := func(*report) {}
	for name, c := range map[string]struct {
		r    *report
		want bool
	}{
		"clean partition":       {partition(none), true},
		"double effect":         {partition(func(r *report) { r.Result.JobsWithDoubleEffect = 1 }), false},
		"unfinished job":        {partition(func(r *report) { r.Result.Completed = 9 }), false},
		"worker stuck":          {partition(func(r *report) { r.WorkersStuck = []string{"w1"} }), false},
		"no takeover":           {partition(func(r *report) { r.Partition.WithTakeover = 0 }), false},
		"nothing refused":       {partition(func(r *report) { r.Partition.StaleTxRefused = 0 }), false},
		"no useful kill":        {partition(func(r *report) { r.Partition.KillsWithTakeover = 0 }), false},
		"clean failover":        {failover(none), true},
		"slow recovery":         {failover(func(r *report) { r.Failover.WorkersBack.Max = new(10.0) }), false},
		"sync loses a job":      {failover(loseOne), false},
		"async loses a job":     {failover(func(r *report) { loseOne(r); r.Config.Async = true }), true},
		"async loses an effect": {failover(func(r *report) { loseOne(r); r.Config.Async = true; r.Result.ActualBalance = 49 }), false},
		"async double effect":   {failover(func(r *report) { r.Config.Async = true; r.Result.JobsWithDoubleEffect = 1 }), false},
		"idle primary":          {failover(func(r *report) { r.Failover.RunningAtDeath = 0 }), false},
		"split brain":           {failover(func(r *report) { r.Failover.OldReadOnly = false }), false},
		"old primary differs":   {failover(func(r *report) { r.Failover.OldSame = false }), false},
	} {
		c.r.judge()
		if err := c.r.verdict(); (err == nil) != c.want {
			t.Errorf("%s: %v", name, err)
		}
	}
}
