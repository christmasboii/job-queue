package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/christmasboii/job-queue/queue"
)

func decode(r *http.Request, into any) error {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	err := d.Decode(into)
	if err == nil {
		// One value only: a second one would be silently ignored otherwise.
		if err = d.Decode(new(json.RawMessage)); err == io.EOF {
			return nil
		} else if err == nil {
			return invalid("body must hold a single JSON value")
		}
	}
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return &apiError{http.StatusRequestEntityTooLarge, "too_large", "body is over 1 MiB"}
	}
	if err == io.EOF {
		return invalid("body is empty")
	}
	return invalid("bad JSON body: %v", err)
}

func (s *server) enqueue(r *http.Request) (int, any, error) {
	var p queue.EnqueueParams
	if err := decode(r, &p); err != nil {
		return 0, nil, err
	}
	if key := r.Header.Get("Idempotency-Key"); key != "" {
		if p.IdempotencyKey != "" && p.IdempotencyKey != key {
			return 0, nil, invalid("Idempotency-Key header and idempotency_key differ")
		}
		p.IdempotencyKey = key
	}
	res, err := s.client.Enqueue(r.Context(), p)
	if err != nil {
		return 0, nil, err
	}
	if res.Duplicate {
		return http.StatusOK, res, nil
	}
	return http.StatusCreated, res, nil
}

func (s *server) enqueueBatch(r *http.Request) (int, any, error) {
	var body struct {
		Jobs []queue.EnqueueParams `json:"jobs"`
	}
	if err := decode(r, &body); err != nil {
		return 0, nil, err
	}
	if n := len(body.Jobs); n < 1 || n > maxBatch {
		return 0, nil, invalid("jobs must hold 1 to %d entries, got %d", maxBatch, n)
	}
	results, err := s.client.EnqueueBatch(r.Context(), body.Jobs)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, map[string]any{"results": results}, nil
}

func (s *server) jobAction(do func(context.Context, int64) (queue.JobRow, error)) func(*http.Request) (int, any, error) {
	return func(r *http.Request) (int, any, error) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil || id < 1 {
			return 0, nil, invalid("job id must be a positive integer")
		}
		job, err := do(r.Context(), id)
		return http.StatusOK, job, err
	}
}

func (s *server) retryDead(r *http.Request) (int, any, error) {
	body := struct {
		Queue string `json:"queue"`
		Kind  string `json:"kind"`
		Limit int    `json:"limit"`
	}{Limit: maxBatch}
	if err := decode(r, &body); err != nil {
		return 0, nil, err
	}
	if body.Limit < 1 || body.Limit > maxRetry {
		return 0, nil, invalid("limit must be 1 to %d", maxRetry)
	}
	n, err := s.client.RetryDead(r.Context(), queue.RetryFilter{Queue: body.Queue, Kind: body.Kind}, body.Limit)
	return http.StatusOK, map[string]int64{"retried": n}, err
}

func (s *server) listJobs(r *http.Request) (int, any, error) {
	q := r.URL.Query()
	f := queue.ListFilter{Queue: q.Get("queue"), State: queue.State(q.Get("state")), Limit: defaultLimit}
	switch f.State {
	case "", queue.StateAvailable, queue.StateRunning, queue.StateCompleted, queue.StateDead, queue.StateCancelled:
	default:
		return 0, nil, invalid("unknown state %q", f.State)
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxLimit {
			return 0, nil, invalid("limit must be 1 to %d", maxLimit)
		}
		f.Limit = n
	}
	if v := q.Get("before_id"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 1 {
			return 0, nil, invalid("before_id must be a positive integer")
		}
		f.BeforeID = n
	}
	jobs, err := s.client.List(r.Context(), f)
	if err != nil {
		return 0, nil, err
	}
	page := struct {
		Jobs         []queue.JobRow `json:"jobs"`
		NextBeforeID int64          `json:"next_before_id,omitempty"` // absent on the last page
	}{Jobs: orEmpty(jobs)}
	if len(jobs) == f.Limit {
		page.NextBeforeID = jobs[len(jobs)-1].ID
	}
	return http.StatusOK, page, nil
}

func (s *server) stats(r *http.Request) (int, any, error) {
	all, err := s.client.Stats(r.Context())
	return http.StatusOK, map[string]any{"queues": orEmpty(all)}, err
}

func (s *server) listSchedules(r *http.Request) (int, any, error) {
	all, err := s.client.ListSchedules(r.Context())
	return http.StatusOK, map[string]any{"schedules": orEmpty(all)}, err
}

func (s *server) getSchedule(r *http.Request) (int, any, error) {
	all, err := s.client.ListSchedules(r.Context())
	if err != nil {
		return 0, nil, err
	}
	for _, sc := range all {
		if sc.Name == r.PathValue("name") {
			return http.StatusOK, sc, nil
		}
	}
	return 0, nil, queue.ErrNotFound
}

func (s *server) putSchedule(r *http.Request) (int, any, error) {
	// Not queue.Schedule: name comes from the path and next_run_at from cron.
	var b struct {
		Cron        string          `json:"cron"`
		Queue       string          `json:"queue"`
		Kind        string          `json:"kind"`
		Payload     json.RawMessage `json:"payload"`
		Priority    int16           `json:"priority"`
		MaxAttempts int             `json:"max_attempts"`
	}
	if err := decode(r, &b); err != nil {
		return 0, nil, err
	}
	saved, err := s.client.UpsertSchedule(r.Context(), queue.Schedule{
		Name: r.PathValue("name"), Cron: b.Cron, Queue: b.Queue, Kind: b.Kind,
		Payload: b.Payload, Priority: b.Priority, MaxAttempts: b.MaxAttempts,
	})
	return http.StatusOK, saved, err
}

func (s *server) deleteSchedule(r *http.Request) (int, any, error) {
	return http.StatusNoContent, nil, s.client.DeleteSchedule(r.Context(), r.PathValue("name"))
}

// orEmpty makes an empty list encode as [] and not null.
func orEmpty[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}
