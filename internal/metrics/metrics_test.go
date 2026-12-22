package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/christmasboii/job-queue/queue"
)

// gather returns every counter and gauge value by name, plus histogram counts.
func gather(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, f := range families {
		for _, m := range f.Metric {
			key := f.GetName()
			for _, l := range m.Label {
				key += "," + l.GetValue()
			}
			switch f.GetType() {
			case dto.MetricType_COUNTER:
				out[key] = m.Counter.GetValue()
			case dto.MetricType_GAUGE:
				out[key] = m.Gauge.GetValue()
			case dto.MetricType_HISTOGRAM:
				out[key] = float64(m.Histogram.GetSampleCount())
			}
		}
	}
	return out
}

func check(t *testing.T, got, want map[string]float64) {
	t.Helper()
	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			t.Errorf("%s = %v (present %v), want %v", k, g, ok, v)
		}
	}
}

func TestWorkerMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	w := NewWorker(reg)
	w.JobClaimed("q", "k", time.Second)
	w.JobFinished("q", "k", "completed", time.Millisecond)
	w.JobFinished("q", "k", "retried", time.Millisecond)
	w.JobsReaped(3, 1)
	check(t, gather(t, reg), map[string]float64{
		"jobqueue_jobs_finished_total,k,completed,q": 1,
		"jobqueue_jobs_finished_total,k,retried,q":   1,
		"jobqueue_job_run_seconds,k,q":               2,
		"jobqueue_job_wait_seconds,k,q":              1,
		"jobqueue_jobs_reaped_total,available":       3,
		"jobqueue_jobs_reaped_total,dead":            1,
	})
}

func TestStatsCollector(t *testing.T) {
	var fail error
	reg := prometheus.NewRegistry()
	reg.MustRegister(NewStatsCollector(func(context.Context) ([]queue.QueueStats, error) {
		return []queue.QueueStats{{
			Queue: "q", Counts: map[queue.State]int64{queue.StateAvailable: 5}, Scheduled: 2, OldestDueSeconds: 1.5,
		}}, fail
	}))
	check(t, gather(t, reg), map[string]float64{
		"jobqueue_stats_up":             1,
		"jobqueue_jobs,q,available":     5,
		"jobqueue_jobs_scheduled,q":     2,
		"jobqueue_oldest_due_seconds,q": 1.5,
	})
	fail = errors.New("down")
	got := gather(t, reg)
	if len(got) != 1 || got["jobqueue_stats_up"] != 0 {
		t.Errorf("during an outage got %v", got)
	}
}
