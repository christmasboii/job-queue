// Package metrics exports worker events and queue depth to Prometheus.
package metrics

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/christmasboii/job-queue/queue"
)

// Worker implements queue.Metrics.
type Worker struct {
	finished *prometheus.CounterVec
	run      *prometheus.HistogramVec
	wait     *prometheus.HistogramVec
	reaped   *prometheus.CounterVec
}

var _ queue.Metrics = (*Worker)(nil)

func NewWorker(reg prometheus.Registerer) *Worker {
	buckets := prometheus.ExponentialBuckets(0.001, 4, 10) // 1ms to about 4m
	w := &Worker{
		finished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jobqueue_jobs_finished_total",
			Help: "Attempts ended, by outcome: completed, retried, dead or lease_lost.",
		}, []string{"queue", "kind", "outcome"}),
		run: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "jobqueue_job_run_seconds", Help: "Time spent in handlers.", Buckets: buckets,
		}, []string{"queue", "kind"}),
		wait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "jobqueue_job_wait_seconds", Help: "Time from run_at to claim.", Buckets: buckets,
		}, []string{"queue", "kind"}),
		reaped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jobqueue_jobs_reaped_total", Help: "Expired leases recovered by this process, by new state.",
		}, []string{"to"}),
	}
	reg.MustRegister(w.finished, w.run, w.wait, w.reaped)
	return w
}

func (w *Worker) JobFinished(q, kind, outcome string, run time.Duration) {
	w.finished.WithLabelValues(q, kind, outcome).Inc()
	w.run.WithLabelValues(q, kind).Observe(run.Seconds())
}

func (w *Worker) JobClaimed(q, kind string, wait time.Duration) {
	w.wait.WithLabelValues(q, kind).Observe(wait.Seconds())
}

func (w *Worker) JobsReaped(toAvailable, toDead int) {
	w.reaped.WithLabelValues(string(queue.StateAvailable)).Add(float64(toAvailable))
	w.reaped.WithLabelValues(string(queue.StateDead)).Add(float64(toDead))
}

// StatsFunc is (*queue.Client).Stats.
type StatsFunc func(context.Context) ([]queue.QueueStats, error)

type statsCollector struct{ stats StatsFunc }

var (
	upDesc        = prometheus.NewDesc("jobqueue_stats_up", "1 if the last read of queue stats worked.", nil, nil)
	jobsDesc      = prometheus.NewDesc("jobqueue_jobs", "Jobs stored, by state.", []string{"queue", "state"}, nil)
	scheduledDesc = prometheus.NewDesc("jobqueue_jobs_scheduled", "Available jobs with run_at in the future.", []string{"queue"}, nil)
	oldestDesc    = prometheus.NewDesc("jobqueue_oldest_due_seconds", "Age of the oldest job due but not claimed.", []string{"queue"}, nil)
)

// NewStatsCollector reads queue stats from the database on each scrape. When
// that fails it reports jobqueue_stats_up 0 and leaves the depth gauges out,
// because a stale or zero depth would look healthy.
func NewStatsCollector(stats StatsFunc) prometheus.Collector {
	return statsCollector{stats}
}

func (c statsCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{upDesc, jobsDesc, scheduledDesc, oldestDesc} {
		ch <- d
	}
}

func (c statsCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	all, err := c.stats(ctx)
	if err != nil {
		slog.Warn("queue stats", "error", err)
		ch <- prometheus.MustNewConstMetric(upDesc, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(upDesc, prometheus.GaugeValue, 1)
	for _, s := range all {
		for state, n := range s.Counts {
			ch <- prometheus.MustNewConstMetric(jobsDesc, prometheus.GaugeValue, float64(n), s.Queue, string(state))
		}
		ch <- prometheus.MustNewConstMetric(scheduledDesc, prometheus.GaugeValue, float64(s.Scheduled), s.Queue)
		ch <- prometheus.MustNewConstMetric(oldestDesc, prometheus.GaugeValue, s.OldestDueSeconds, s.Queue)
	}
}
