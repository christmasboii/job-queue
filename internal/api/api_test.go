package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/queue"
)

type fixture struct {
	t    *testing.T
	pool *pgxpool.Pool
	url  string
}

// setup serves a migrated schema of its own.
func setup(t *testing.T, token string) *fixture {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		if os.Getenv("CI") == "true" {
			t.Fatal("TEST_DATABASE_URL must be set in CI")
		}
		t.Skip("TEST_DATABASE_URL not set")
	}
	schema := fmt.Sprintf("jq_api_test_%d", time.Now().UnixNano())
	if err := db.ResetSchema(t.Context(), url, schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// t.Context() has ended by the time cleanups run.
		if err := db.DropSchema(context.Background(), url, schema); err != nil {
			t.Error(err)
		}
	})
	pool, err := db.Open(t.Context(), url, schema, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := queue.Migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	return serve(t, pool, token)
}

func serve(t *testing.T, pool *pgxpool.Pool, token string) *fixture {
	srv := httptest.NewServer(New(pool, token))
	t.Cleanup(srv.Close)
	return &fixture{t, pool, srv.URL}
}

type response struct {
	status int
	header http.Header
	body   string
}

func (f *fixture) do(method, path, body string, headers ...string) response {
	f.t.Helper()
	req, err := http.NewRequestWithContext(f.t.Context(), method, f.url+path, strings.NewReader(body))
	if err != nil {
		f.t.Fatal(err)
	}
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		f.t.Fatal(err)
	}
	return response{res.StatusCode, res.Header, string(b)}
}

// ok fails the test unless the status matches, then decodes the body.
func ok[T any](t *testing.T, r response, status int) T {
	t.Helper()
	var v T
	if r.status != status {
		t.Fatalf("status %d, want %d: %s", r.status, status, r.body)
	}
	if err := json.Unmarshal([]byte(r.body), &v); err != nil {
		t.Fatalf("%v in %s", err, r.body)
	}
	return v
}

func wantError(t *testing.T, r response, status int, code string) string {
	t.Helper()
	v := ok[struct {
		Error struct{ Code, Message string }
	}](t, r, status)
	if v.Error.Code != code || v.Error.Message == "" {
		t.Errorf("error = %+v, want code %s", v.Error, code)
	}
	if ct := r.header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("content type %q", ct)
	}
	return v.Error.Message
}

func TestEnqueueAndGet(t *testing.T) {
	f := setup(t, "")
	body := `{"queue":"mail","kind":"send","payload":{"to":"a"},"priority":3,"max_attempts":7}`
	res := ok[queue.EnqueueResult](t, f.do("POST", "/v1/jobs", body, "Idempotency-Key", "k1"), 201)
	j := res.Job
	if res.Duplicate || j.ID == 0 || j.Queue != "mail" || j.Kind != "send" || j.Priority != 3 ||
		j.MaxAttempts != 7 || j.State != queue.StateAvailable || j.IdempotencyKey == nil || *j.IdempotencyKey != "k1" {
		t.Errorf("got %+v", res)
	}
	// Same key through the body this time: one job, answered with 200.
	dup := ok[queue.EnqueueResult](t, f.do("POST", "/v1/jobs", `{"queue":"mail","kind":"send","idempotency_key":"k1"}`), 200)
	if !dup.Duplicate || dup.Job.ID != j.ID {
		t.Errorf("duplicate = %+v", dup)
	}
	got := ok[queue.JobRow](t, f.do("GET", fmt.Sprintf("/v1/jobs/%d", j.ID), ""), 200)
	var payload map[string]string
	if json.Unmarshal(got.Payload, &payload); got.ID != j.ID || payload["to"] != "a" {
		t.Errorf("got %+v", got)
	}
}

func TestEnqueueRejects(t *testing.T) {
	f := setup(t, "")
	for name, body := range map[string]string{
		"empty body":      ``,
		"not JSON":        `{`,
		"unknown field":   `{"kind":"a","nope":1}`,
		"wrong type":      `{"kind":5}`,
		"priority range":  `{"kind":"a","priority":70000}`,
		"two values":      `{"kind":"a"}{"kind":"b"}`,
		"trailing text":   `{"kind":"a"} x`,
		"missing kind":    `{}`,
		"negative tries":  `{"kind":"a","max_attempts":-1}`,
		"NUL in payload":  `{"kind":"a","payload":{"x":"\u0000"}}`,
		"NUL in the kind": `{"kind":"a\u0000"}`,
	} {
		t.Run(name, func(t *testing.T) { wantError(t, f.do("POST", "/v1/jobs", body), 400, "invalid") })
	}
	wantError(t, f.do("POST", "/v1/jobs", `{"kind":"a","idempotency_key":"x"}`, "Idempotency-Key", "y"), 400, "invalid")

	pad := strings.Repeat("x", maxBody)
	wantError(t, f.do("POST", "/v1/jobs", `{"kind":"a","payload":"`+pad+`"}`), 413, "too_large")

	if jobs, err := queue.NewClient(f.pool).List(t.Context(), queue.ListFilter{Limit: 10}); err != nil || len(jobs) != 0 {
		t.Errorf("rejected requests left %d jobs (%v)", len(jobs), err)
	}
}

func TestBatch(t *testing.T) {
	f := setup(t, "")
	type batch struct{ Results []queue.EnqueueResult }
	r := ok[batch](t, f.do("POST", "/v1/jobs/batch",
		`{"jobs":[{"kind":"a"},{"kind":"b","idempotency_key":"k"},{"kind":"c","idempotency_key":"k"}]}`), 200)
	if len(r.Results) != 3 || r.Results[0].Job.Kind != "a" || r.Results[1].Job.Kind != "b" ||
		!r.Results[2].Duplicate || r.Results[2].Job.ID != r.Results[1].Job.ID {
		t.Errorf("got %+v", r)
	}
	jobs := func(n int) string {
		return `{"jobs":[` + strings.TrimSuffix(strings.Repeat(`{"kind":"a"},`, n), ",") + `]}`
	}
	if r := ok[batch](t, f.do("POST", "/v1/jobs/batch", jobs(maxBatch)), 200); len(r.Results) != maxBatch {
		t.Errorf("got %d results", len(r.Results))
	}
	wantError(t, f.do("POST", "/v1/jobs/batch", jobs(maxBatch+1)), 400, "invalid")
	wantError(t, f.do("POST", "/v1/jobs/batch", jobs(0)), 400, "invalid")
	wantError(t, f.do("POST", "/v1/jobs/batch", `{"jobs":[{"kind":"ok"},{"kind":""}]}`), 400, "invalid")
	list := ok[struct{ Jobs []queue.JobRow }](t, f.do("GET", "/v1/jobs?limit=1", ""), 200)
	if list.Jobs[0].Kind == "ok" {
		t.Error("part of a rejected batch was stored")
	}
}

func TestListPages(t *testing.T) {
	f := setup(t, "")
	type page struct {
		Jobs         []queue.JobRow
		NextBeforeID int64 `json:"next_before_id"`
	}
	if r := f.do("GET", "/v1/jobs", ""); !strings.Contains(r.body, `"jobs":[]`) {
		t.Errorf("empty list = %s", r.body)
	}
	ok[any](t, f.do("POST", "/v1/jobs/batch",
		`{"jobs":[{"kind":"a"},{"kind":"b"},{"kind":"c"},{"kind":"d","queue":"other"}]}`), 200)

	first := ok[page](t, f.do("GET", "/v1/jobs?queue=default&state=available&limit=2", ""), 200)
	if len(first.Jobs) != 2 || first.Jobs[0].Kind != "c" || first.Jobs[1].Kind != "b" || first.NextBeforeID != first.Jobs[1].ID {
		t.Fatalf("first page %+v", first)
	}
	rest := ok[page](t, f.do("GET", fmt.Sprintf("/v1/jobs?queue=default&limit=2&before_id=%d", first.NextBeforeID), ""), 200)
	if len(rest.Jobs) != 1 || rest.Jobs[0].Kind != "a" || rest.NextBeforeID != 0 {
		t.Errorf("last page %+v", rest)
	}
	if dead := ok[page](t, f.do("GET", "/v1/jobs?state=dead", ""), 200); len(dead.Jobs) != 0 {
		t.Errorf("dead = %+v", dead)
	}
	for _, q := range []string{"state=nope", "limit=0", "limit=501", "limit=x", "before_id=x", "before_id=-1"} {
		wantError(t, f.do("GET", "/v1/jobs?"+q, ""), 400, "invalid")
	}
}

func TestCancelAndRetry(t *testing.T) {
	f := setup(t, "")
	id := ok[queue.EnqueueResult](t, f.do("POST", "/v1/jobs", `{"kind":"a"}`), 201).Job.ID
	path := fmt.Sprintf("/v1/jobs/%d", id)
	wantError(t, f.do("POST", path+"/retry", ""), 409, "invalid_state")
	if j := ok[queue.JobRow](t, f.do("POST", path+"/cancel", ""), 200); j.State != queue.StateCancelled {
		t.Errorf("state %s", j.State)
	}
	wantError(t, f.do("POST", path+"/cancel", ""), 409, "invalid_state")
	if j := ok[queue.JobRow](t, f.do("POST", path+"/retry", ""), 200); j.State != queue.StateAvailable {
		t.Errorf("state %s", j.State)
	}
	for _, r := range []response{
		f.do("GET", "/v1/jobs/999999", ""),
		f.do("POST", "/v1/jobs/999999/retry", ""),
		f.do("POST", "/v1/jobs/999999/cancel", ""),
	} {
		wantError(t, r, 404, "not_found")
	}
	for _, bad := range []string{"abc", "0", "-1", "99999999999999999999"} {
		wantError(t, f.do("GET", "/v1/jobs/"+bad, ""), 400, "invalid")
	}
}

func TestSchedules(t *testing.T) {
	f := setup(t, "")
	if r := f.do("GET", "/v1/schedules", ""); r.status != 200 || !strings.Contains(r.body, `"schedules":[]`) {
		t.Errorf("empty list = %s", r.body)
	}
	saved := ok[queue.Schedule](t, f.do("PUT", "/v1/schedules/nightly", `{"cron":"0 3 * * *","kind":"report"}`), 200)
	if saved.Name != "nightly" || saved.Kind != "report" || !saved.NextRunAt.After(time.Now()) {
		t.Errorf("saved %+v", saved)
	}
	ok[queue.Schedule](t, f.do("PUT", "/v1/schedules/nightly", `{"cron":"0 4 * * *","kind":"report"}`), 200)
	if got := ok[queue.Schedule](t, f.do("GET", "/v1/schedules/nightly", ""), 200); got.Cron != "0 4 * * *" {
		t.Errorf("got %+v", got)
	}
	if all := ok[struct{ Schedules []queue.Schedule }](t, f.do("GET", "/v1/schedules", ""), 200); len(all.Schedules) != 1 {
		t.Errorf("list %+v", all)
	}
	wantError(t, f.do("PUT", "/v1/schedules/x", `{"cron":"whenever","kind":"a"}`), 400, "invalid")
	wantError(t, f.do("PUT", "/v1/schedules/x", `{"cron":"@hourly","kind":"a","name":"y"}`), 400, "invalid")
	if r := f.do("DELETE", "/v1/schedules/nightly", ""); r.status != 204 || r.body != "" {
		t.Errorf("delete = %+v", r)
	}
	wantError(t, f.do("DELETE", "/v1/schedules/nightly", ""), 404, "not_found")
	wantError(t, f.do("GET", "/v1/schedules/nightly", ""), 404, "not_found")
}

func TestStatsHealthAndMetrics(t *testing.T) {
	f := setup(t, "")
	ok[any](t, f.do("POST", "/v1/jobs", `{"kind":"a","queue":"mail"}`), 201)
	stats := ok[struct{ Queues []queue.QueueStats }](t, f.do("GET", "/v1/stats", ""), 200)
	if len(stats.Queues) != 1 || stats.Queues[0].Queue != "mail" || stats.Queues[0].Counts[queue.StateAvailable] != 1 {
		t.Errorf("stats %+v", stats)
	}
	ok[any](t, f.do("GET", "/healthz", ""), 200)
	ok[any](t, f.do("GET", "/readyz", ""), 200)
	m := f.do("GET", "/metrics", "")
	for _, want := range []string{
		"jobqueue_stats_up 1",
		`jobqueue_jobs{queue="mail",state="available"} 1`,
		`jobqueue_oldest_due_seconds{queue="mail"}`,
		`jobqueue_http_request_seconds_count{route="POST /v1/jobs",status="201"} 1`,
	} {
		if !strings.Contains(m.body, want) {
			t.Errorf("metrics lack %s", want)
		}
	}
}

func TestAuth(t *testing.T) {
	f := setup(t, "s3cret")
	for _, header := range []string{"", "s3cret", "Bearer", "Bearer ", "Bearer wrong", "Basic s3cret", "Bearer s3cret2"} {
		r := f.do("GET", "/v1/stats", "", "Authorization", header)
		wantError(t, r, 401, "unauthorized")
		if r.header.Get("WWW-Authenticate") != "Bearer" || strings.Contains(r.body, "s3cret") {
			t.Errorf("%q: %+v", header, r)
		}
	}
	// Every /v1 route is protected, whatever the method.
	for _, route := range []string{
		"POST /v1/jobs", "POST /v1/jobs/batch", "GET /v1/jobs", "GET /v1/jobs/1", "POST /v1/jobs/1/retry",
		"POST /v1/jobs/1/cancel", "POST /v1/jobs/retry-dead", "GET /v1/overview", "GET /v1/schedules", "GET /v1/schedules/a", "PUT /v1/schedules/a", "DELETE /v1/schedules/a",
	} {
		method, path, _ := strings.Cut(route, " ")
		wantError(t, f.do(method, path, `{"kind":"a"}`), 401, "unauthorized")
	}
	ok[any](t, f.do("GET", "/v1/stats", "", "Authorization", "bearer s3cret"), 200)
	for _, open := range []string{"/healthz", "/readyz", "/metrics"} {
		if r := f.do("GET", open, ""); r.status != 200 {
			t.Errorf("%s = %d", open, r.status)
		}
	}
}

func TestUnknownRoutes(t *testing.T) {
	f := setup(t, "")
	wantError(t, f.do("GET", "/nope", ""), 404, "not_found")
	r := f.do("DELETE", "/v1/jobs", "")
	wantError(t, r, 405, "method_not_allowed")
	if allow := r.header.Get("Allow"); !strings.Contains(allow, "POST") {
		t.Errorf("Allow = %q", allow)
	}
}

func TestDatabaseDown(t *testing.T) {
	// A port that was just free: connections to it are refused.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	pool, err := db.Open(t.Context(), "postgres://secretuser:secretpass@"+addr+"/secretdb", "", 2)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	f := serve(t, pool, "")
	for _, r := range []response{
		f.do("POST", "/v1/jobs", `{"kind":"a"}`),
		f.do("POST", "/v1/jobs/batch", `{"jobs":[{"kind":"a"}]}`),
		f.do("GET", "/v1/jobs", ""),
		f.do("GET", "/v1/jobs/1", ""),
		f.do("GET", "/v1/stats", ""),
		f.do("GET", "/v1/overview", ""),
		f.do("POST", "/v1/jobs/retry-dead", `{}`),
		f.do("GET", "/v1/schedules", ""),
		f.do("GET", "/readyz", ""),
	} {
		wantError(t, r, 503, "unavailable")
		if strings.Contains(r.body, "secret") || strings.Contains(r.body, "127.0.0.1") || strings.Contains(r.body, "dial") {
			t.Errorf("leaks details: %s", r.body)
		}
	}
	if r := f.do("GET", "/healthz", ""); r.status != 200 {
		t.Errorf("healthz = %d: the process is fine", r.status)
	}
	if r := f.do("GET", "/metrics", ""); r.status != 200 || !strings.Contains(r.body, "jobqueue_stats_up 0") {
		t.Errorf("metrics during an outage: %d", r.status)
	}
}

func TestErrorMapping(t *testing.T) {
	for _, c := range []struct {
		err    error
		status int
	}{
		{queue.ErrInvalid, 400},
		{queue.ErrNotFound, 404},
		{queue.ErrInvalidState, 409},
		{&pgconn.PgError{Code: "22P05"}, 400}, // untranslatable character
		{&pgconn.PgError{Code: "57P01"}, 503}, // server shutting down
		{&pgconn.PgError{Code: "53300"}, 503}, // too many connections
		{&pgconn.PgError{Code: "42P01"}, 500}, // no such table: not migrated
		{context.DeadlineExceeded, 503},
		{io.ErrUnexpectedEOF, 503},
		{pgconn.ErrConnClosed, 503},
		{errors.New("password is hunter2"), 500},
	} {
		e := toAPIError(fmt.Errorf("queue: x: %w", c.err))
		if e.status != c.status {
			t.Errorf("%v: status %d, want %d", c.err, e.status, c.status)
		}
		if e.status >= 500 && strings.Contains(e.message, c.err.Error()) {
			t.Errorf("%v leaks into %q", c.err, e.message)
		}
	}
}
