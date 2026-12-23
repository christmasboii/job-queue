package api

import (
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/christmasboii/job-queue/queue"
)

const (
	overviewDead = 10
	overviewJobs = 20
	chartBucket  = 5 * time.Second
	chartBuckets = 60
)

// history is what only a read of the whole table can tell.
type history struct {
	at         time.Time
	stats      []queue.QueueStats
	throughput queue.Throughput
}

type throughputJSON struct {
	CountedAt     time.Time `json:"counted_at"`
	Start         time.Time `json:"start"`
	BucketSeconds float64   `json:"bucket_seconds"`
	Completed     []int64   `json:"completed"`
}

// overview answers with all that the dashboard shows. Payloads are left out.
// throughput is null, and the counts of completed and cancelled are missing,
// when the history could not be read.
func (s *server) overview(r *http.Request) (int, any, error) {
	ctx, q := r.Context(), r.URL.Query()
	jobs, err := s.client.List(ctx, queue.ListFilter{
		Queue: q.Get("queue"), State: queue.State(q.Get("state")), Limit: overviewJobs, OmitPayload: true,
	})
	if err != nil {
		return 0, nil, err
	}
	dead, err := s.client.List(ctx, queue.ListFilter{State: queue.StateDead, Limit: overviewDead, OmitPayload: true})
	if err != nil {
		return 0, nil, err
	}
	schedules, err := s.client.ListSchedules(ctx)
	if err != nil {
		return 0, nil, err
	}
	live, err := s.live.get(ctx)
	if err != nil {
		return 0, nil, err
	}
	past, err := s.past.get(ctx)
	if err != nil {
		return 0, nil, err
	}
	body := struct {
		Now        time.Time          `json:"now"`
		Queues     []queue.QueueStats `json:"queues"`
		Throughput *throughputJSON    `json:"throughput"`
		Dead       []queue.JobRow     `json:"dead"`
		Jobs       []queue.JobRow     `json:"jobs"`
		Schedules  []queue.Schedule   `json:"schedules"`
	}{Now: time.Now(), Queues: live, Dead: orEmpty(dead), Jobs: orEmpty(jobs), Schedules: orEmpty(schedules)}
	if past != nil {
		body.Queues = withHistory(live, past.stats)
		body.Throughput = &throughputJSON{past.at, past.throughput.Start, past.throughput.Bucket.Seconds(), past.throughput.Completed}
	}
	return http.StatusOK, body, nil
}

// withHistory adds the counts of completed and cancelled jobs from past, which
// is older, to live. It copies, because other requests share both.
func withHistory(live, past []queue.QueueStats) []queue.QueueStats {
	byName := map[string]queue.QueueStats{}
	for _, all := range [][]queue.QueueStats{live, past} {
		for _, q := range all {
			if _, ok := byName[q.Queue]; !ok {
				byName[q.Queue] = queue.QueueStats{Queue: q.Queue, Counts: map[queue.State]int64{
					queue.StateAvailable: 0, queue.StateRunning: 0, queue.StateDead: 0,
					queue.StateCompleted: 0, queue.StateCancelled: 0,
				}}
			}
		}
	}
	for _, q := range live {
		merged := byName[q.Queue]
		for state, n := range q.Counts {
			merged.Counts[state] = n
		}
		merged.Scheduled, merged.OldestDueSeconds = q.Scheduled, q.OldestDueSeconds
		byName[q.Queue] = merged
	}
	for _, q := range past {
		for _, state := range []queue.State{queue.StateCompleted, queue.StateCancelled} {
			byName[q.Queue].Counts[state] = q.Counts[state]
		}
	}
	out := make([]queue.QueueStats, 0, len(byName))
	for _, q := range byName {
		out = append(out, q)
	}
	slices.SortFunc(out, func(a, b queue.QueueStats) int { return cmp.Compare(a.Queue, b.Queue) })
	return out
}

// historyReader does not return errors: a table too large to read in time must
// not hide the live counts, nor be read again at every poll.
func historyReader(c *queue.Client) func(context.Context) (*history, error) {
	return func(ctx context.Context) (*history, error) {
		h := &history{at: time.Now()}
		var err error
		if h.stats, err = c.Stats(ctx); err == nil {
			h.throughput, err = c.Throughput(ctx, chartBucket, chartBuckets)
		}
		if err != nil {
			slog.Warn("dashboard: counting finished jobs", "error", err)
			return nil, nil
		}
		return h, nil
	}
}

const (
	readTimeout = 5 * time.Second
	// A value is read again after this many times as long as reading it took,
	// so that however many dashboards are open and however large the table is,
	// the database spends about 2% of its time on it (8% at worst, at the
	// upper bound).
	readRest    = 50
	minReadRest = time.Second
	maxReadRest = time.Minute
)

// throttled shares one value between all requests and limits how often it is
// read from the database.
type throttled[T any] struct {
	read  func(context.Context) (T, error)
	turn  chan struct{} // holds one token; whoever has it may use the fields below
	value T
	until time.Time
}

func throttle[T any](read func(context.Context) (T, error)) *throttled[T] {
	t := &throttled[T]{read: read, turn: make(chan struct{}, 1)}
	t.turn <- struct{}{}
	return t
}

func (t *throttled[T]) get(ctx context.Context) (T, error) {
	var none T
	select {
	case <-t.turn:
		defer func() { t.turn <- struct{}{} }()
	case <-ctx.Done():
		return none, ctx.Err()
	}
	start := time.Now()
	if start.Before(t.until) {
		return t.value, nil
	}
	// Detached from the request: others are waiting for the same read.
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), readTimeout)
	defer cancel()
	value, err := t.read(readCtx)
	if err != nil {
		return none, err
	}
	t.value = value
	t.until = time.Now().Add(min(max(readRest*time.Since(start), minReadRest), maxReadRest))
	return value, nil
}
