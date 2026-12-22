package main

import (
	"testing"
	"time"
)

func TestVerdict(t *testing.T) {
	good := result{
		JobsInDatabase: 10, Completed: 10, EffectRows: 10,
		ExpectedBalance: 55, ActualBalance: 55, RedeliveredJobs: 1,
	}
	hit := fleet{killsWithJobs: 1, stalledAsLost: 1}
	for name, c := range map[string]struct {
		mode    string
		change  func(*result)
		fleet   fleet
		wantErr bool
	}{
		"clean tx":              {modeTx, func(*result) {}, hit, false},
		"clean naive":           {modeNaive, func(*result) {}, hit, false},
		"double effect tx":      {modeTx, func(r *result) { r.JobsWithDoubleEffect = 1 }, hit, true},
		"double effect naive":   {modeNaive, func(r *result) { r.JobsWithDoubleEffect = 1 }, hit, false},
		"balance off tx":        {modeTx, func(r *result) { r.ActualBalance = 56 }, hit, true},
		"payloads changed":      {modeTx, func(r *result) { r.ExpectedBalance, r.ActualBalance = 9, 9 }, hit, true},
		"account off tx":        {modeTx, func(r *result) { r.WrongAccounts = 2 }, hit, true},
		"no effect tx":          {modeTx, func(r *result) { r.JobsWithoutEffect = 1 }, hit, true},
		"no effect naive":       {modeNaive, func(r *result) { r.JobsWithoutEffect = 1 }, hit, true},
		"dead job tx":           {modeTx, func(r *result) { r.Completed, r.Dead = 9, 1 }, hit, true},
		"dead job naive":        {modeNaive, func(r *result) { r.Completed, r.Dead = 9, 1 }, hit, true},
		"job missing":           {modeTx, func(r *result) { r.JobsInDatabase, r.Completed = 9, 9 }, hit, true},
		"faults never happened": {modeTx, func(*result) {}, fleet{}, true},
	} {
		r := good
		c.change(&r)
		rep := newReport(config{Mode: c.mode, Jobs: 10}, enqueued{jobs: 10, sum: 55}, &c.fleet, r, time.Second)
		if err := rep.verdict(); (err != nil) != c.wantErr {
			t.Errorf("%s: verdict %v, want error %v", name, err, c.wantErr)
		}
	}
}
