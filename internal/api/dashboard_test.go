package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/christmasboii/job-queue/queue"
)

type overviewBody struct {
	Now        time.Time
	Queues     []queue.QueueStats
	Throughput *throughputJSON
	Dead, Jobs []queue.JobRow
	Schedules  []queue.Schedule
}

func (f *fixture) exec(sql string, args ...any) {
	f.t.Helper()
	if _, err := f.pool.Exec(f.t.Context(), sql, args...); err != nil {
		f.t.Fatal(err)
	}
}

func TestDashboardPage(t *testing.T) {
	f := setup(t, "s3cret") // the page itself needs no token, or nobody could enter one
	page := f.do("GET", "/", "")
	for path, contentType := range map[string]string{
		"/": "text/html; charset=utf-8", "/dashboard.js": "text/javascript; charset=utf-8", "/dashboard.css": "text/css; charset=utf-8",
	} {
		r := f.do("GET", path, "")
		if r.status != 200 || r.body == "" || r.header.Get("Content-Type") != contentType || r.header.Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("%s: %d %v", path, r.status, r.header)
		}
	}
	csp := page.header.Get("Content-Security-Policy")
	for _, want := range []string{"default-src 'none'", "script-src 'self';", "style-src 'self';", "frame-ancestors 'none'", "base-uri 'none'"} {
		if !strings.Contains(csp, want) {
			t.Errorf("policy lacks %s: %s", want, csp)
		}
	}
	if strings.Contains(csp, "unsafe") {
		t.Errorf("unsafe policy: %s", csp)
	}
	// The policy would block these, so the page would be broken.
	if m := regexp.MustCompile(`(?i)<script>|<style|\sstyle=|\son[a-z]+=|(src|href)="(https?:)?//`).FindString(page.body); m != "" {
		t.Errorf("page has inline code or an outside resource: %s", m)
	}
	// A guard, not a proof: names, errors and queues come from strangers.
	script := f.do("GET", "/dashboard.js", "").body
	if m := regexp.MustCompile(`innerHTML|outerHTML|insertAdjacentHTML|document\.write|eval\(|new Function|localStorage`).FindString(script); m != "" {
		t.Errorf("script uses %s", m)
	}
	wantError(t, f.do("POST", "/", ""), 405, "method_not_allowed")
	wantError(t, f.do("GET", "/index.html", ""), 404, "not_found")
}

func TestOverview(t *testing.T) {
	f := setup(t, "")
	r := f.do("GET", "/v1/overview", "")
	for _, empty := range []string{`"queues":[]`, `"dead":[]`, `"jobs":[]`, `"schedules":[]`} {
		if !strings.Contains(r.body, empty) {
			t.Errorf("empty overview lacks %s: %s", empty, r.body)
		}
	}
	f = setup(t, "")
	ok[any](t, f.do("POST", "/v1/jobs/batch", `{"jobs":[{"kind":"wait","payload":{"big":"SECRET"}},
		{"kind":"later","run_at":"2999-01-01T00:00:00Z"},{"kind":"done","queue":"old"},{"kind":"bad","queue":"mail"}]}`), 200)
	ok[any](t, f.do("PUT", "/v1/schedules/nightly", `{"cron":"0 3 * * *","kind":"report"}`), 200)
	f.exec(`UPDATE jobs SET state = 'completed', finished_at = now() - interval '1 minute' WHERE kind = 'done'`)
	f.exec(`UPDATE jobs SET state = 'dead', last_error = 'why', finished_at = now() WHERE kind = 'bad'`)

	r = f.do("GET", "/v1/overview", "")
	if strings.Contains(r.body, "SECRET") {
		t.Error("payloads are in the overview")
	}
	o := ok[overviewBody](t, r, 200)
	if len(o.Queues) != 3 || o.Queues[0].Queue != "default" || o.Queues[1].Queue != "mail" || o.Queues[2].Queue != "old" {
		t.Fatalf("queues %+v", o.Queues)
	}
	if d := o.Queues[0]; d.Counts[queue.StateAvailable] != 2 || d.Scheduled != 1 || len(d.Counts) != 5 {
		t.Errorf("default %+v", d)
	}
	if o.Queues[1].Counts[queue.StateDead] != 1 || o.Queues[2].Counts[queue.StateCompleted] != 1 {
		t.Errorf("queues %+v", o.Queues)
	}
	var completed int64
	for _, n := range o.Throughput.Completed {
		completed += n
	}
	if completed != 1 || len(o.Throughput.Completed) != chartBuckets || o.Throughput.BucketSeconds != chartBucket.Seconds() {
		t.Errorf("throughput %+v", o.Throughput)
	}
	if len(o.Dead) != 1 || *o.Dead[0].LastError != "why" || len(o.Jobs) != 4 || len(o.Schedules) != 1 {
		t.Errorf("overview %+v", o)
	}

	// The filters choose the jobs and nothing else.
	o = ok[overviewBody](t, f.do("GET", "/v1/overview?queue=default&state=available", ""), 200)
	if len(o.Jobs) != 2 || len(o.Dead) != 1 || len(o.Queues) != 3 {
		t.Errorf("filtered %+v", o)
	}
	wantError(t, f.do("GET", "/v1/overview?state=nope", ""), 400, "invalid")
}

// A history that cannot be read must not take the live counts down with it.
func TestOverviewWithoutHistory(t *testing.T) {
	f := setup(t, "")
	ok[any](t, f.do("POST", "/v1/jobs", `{"kind":"a"}`), 201)
	c := queue.NewClient(f.pool)
	s := &server{pool: f.pool, client: c, live: throttle(c.LiveStats), past: throttle(func(ctx context.Context) (*history, error) {
		ctx, cancel := context.WithTimeout(ctx, time.Nanosecond)
		defer cancel()
		return historyReader(c)(ctx)
	})}
	req, _ := http.NewRequestWithContext(t.Context(), "GET", "/v1/overview", nil)
	status, body, err := s.overview(req)
	if status != 200 || err != nil {
		t.Fatalf("%d %v", status, err)
	}
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"throughput":null`) || !strings.Contains(string(b), `"available":1`) || strings.Contains(string(b), `"completed"`) {
		t.Errorf("got %s", b)
	}
}

func TestThrottled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reads, took := 0, 100*time.Millisecond
		var fail error
		c := throttle(func(ctx context.Context) (int, error) {
			reads++
			n := reads // before the sleep: a second reader at the same time would show
			select {
			case <-time.After(took):
				return n, fail
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
		get := func(want int) {
			t.Helper()
			if v, err := c.get(t.Context()); v != want || err != nil {
				t.Errorf("got %d %v, want %d", v, err, want)
			}
		}
		// One reader for all, even if the first of them gives up.
		impatient, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		var wg sync.WaitGroup
		wg.Go(func() { c.get(impatient) })
		synctest.Wait()
		for range 5 {
			wg.Go(func() { get(1) })
		}
		wg.Wait()

		time.Sleep(readRest*took - time.Millisecond)
		get(1)
		time.Sleep(time.Millisecond)
		took = 2 * time.Second
		get(2)
		time.Sleep(maxReadRest) // and not 50 times 2 s
		fail = errors.New("down")
		if _, err := c.get(t.Context()); err != fail {
			t.Errorf("error %v", err)
		}
		fail, took = nil, 0
		get(4) // an error is not kept
		time.Sleep(minReadRest - time.Millisecond)
		get(4)
		time.Sleep(time.Millisecond)
		took = time.Hour
		start := time.Now()
		if _, err := c.get(t.Context()); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != readTimeout {
			t.Errorf("a read that hangs: %v after %v", err, time.Since(start))
		}
	})
}

func TestRetryDeadRoute(t *testing.T) {
	f := setup(t, "")
	f.exec(`INSERT INTO jobs (queue, kind, payload, priority, state, max_attempts, allowance, run_at)
		SELECT q, k, '{}', 0, 'dead', 1, 1, now() FROM unnest(ARRAY['mail', 'other']) q, unnest(ARRAY['a', 'b']) k, generate_series(1, 3)`)
	retried := func(body string, want int64) {
		t.Helper()
		if r := ok[map[string]int64](t, f.do("POST", "/v1/jobs/retry-dead", body), 200); r["retried"] != want || len(r) != 1 {
			t.Errorf("%s: %v, want %d", body, r, want)
		}
	}
	retried(`{"queue":"mail","kind":"a","limit":2}`, 2)
	retried(`{"queue":"mail"}`, 4)
	retried(`{"kind":"b"}`, 3)
	retried(`{}`, 3)
	retried(`{}`, 0)
	for _, bad := range []string{``, `{"limit":0}`, `{"limit":-1}`, `{"limit":10001}`, `{"queues":"mail"}`, `{"queue":"a\u0000"}`} {
		wantError(t, f.do("POST", "/v1/jobs/retry-dead", bad), 400, "invalid")
	}
}

func TestCrossOriginWritesAreRefused(t *testing.T) {
	f := setup(t, "")
	const body = `{"kind":"a"}`
	for name, headers := range map[string][]string{
		"modern browser":  {"Sec-Fetch-Site", "cross-site", "Origin", "https://evil.example"},
		"another port":    {"Sec-Fetch-Site", "same-site", "Origin", "http://127.0.0.1:1"},
		"older browser":   {"Origin", "https://evil.example"},
		"sandboxed frame": {"Origin", "null"},
		"form post":       {"Origin", "https://evil.example", "Content-Type", "text/plain"},
	} {
		wantError(t, f.do("POST", "/v1/jobs", body, headers...), 403, "cross_origin")
		wantError(t, f.do("POST", "/v1/jobs/retry-dead", `{}`, headers...), 403, "cross_origin")
		wantError(t, f.do("PUT", "/v1/schedules/x", `{"cron":"@hourly","kind":"a"}`, headers...), 403, "cross_origin")
		wantError(t, f.do("DELETE", "/v1/schedules/x", "", headers...), 403, "cross_origin")
		if t.Failed() {
			t.Fatal(name)
		}
	}
	if o := ok[overviewBody](t, f.do("GET", "/v1/overview", ""), 200); len(o.Jobs)+len(o.Schedules) != 0 {
		t.Errorf("a refused write was carried out: %+v", o)
	}
	ok[any](t, f.do("POST", "/v1/jobs", body), 201) // curl
	ok[any](t, f.do("POST", "/v1/jobs", body, "Sec-Fetch-Site", "same-origin", "Origin", f.url), 201)
	ok[any](t, f.do("POST", "/v1/jobs", body, "Origin", f.url), 201)
	r := f.do("GET", "/v1/jobs", "", "Sec-Fetch-Site", "cross-site", "Origin", "https://evil.example")
	if r.status != 200 || r.header.Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("a cross-origin read must work and stay unreadable for the other site: %+v", r)
	}
}

func TestHostileTextIsServedAsData(t *testing.T) {
	f := setup(t, "")
	const evil = `</script><img src=x onerror=alert(1)>"'&`
	quoted, err := json.Marshal(evil)
	if err != nil {
		t.Fatal(err)
	}
	ok[any](t, f.do("POST", "/v1/jobs", fmt.Sprintf(`{"queue":%[1]s,"kind":%[1]s,"payload":{"x":%[1]s}}`, quoted)), 201)
	f.exec(`UPDATE jobs SET state = 'dead', last_error = $1`, evil)
	for _, path := range []string{"/v1/overview", "/v1/jobs", "/v1/jobs/1", "/v1/stats", "/v1/jobs?state=%3Cscript%3E"} {
		r := f.do("GET", path, "")
		if strings.ContainsAny(r.body, "<>") || r.header.Get("Content-Type") != "application/json" || r.header.Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("%s: %v %s", path, r.header, r.body)
		}
	}
	o := ok[overviewBody](t, f.do("GET", "/v1/overview", ""), 200)
	if o.Queues[0].Queue != evil || o.Dead[0].Kind != evil || *o.Dead[0].LastError != evil {
		t.Errorf("text was changed: %+v", o)
	}
}
