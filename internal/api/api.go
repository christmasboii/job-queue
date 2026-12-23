// Package api serves the queue over HTTP.
package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/christmasboii/job-queue/internal/metrics"
	"github.com/christmasboii/job-queue/queue"
)

const (
	maxBody      = 1 << 20
	maxBatch     = 1000
	maxRetry     = 10_000
	defaultLimit = 50
	maxLimit     = 500
	// dbTimeout is below the server's write timeout, so a hung database still
	// gets the caller a 503 instead of a dropped connection.
	dbTimeout = 10 * time.Second
)

type server struct {
	pool   *pgxpool.Pool
	client *queue.Client
	live   *throttled[[]queue.QueueStats]
	past   *throttled[*history]
}

// New returns the handler for every route. A non-empty token is required as a
// bearer token on /v1 routes only.
func New(pool *pgxpool.Pool, token string) http.Handler {
	client := queue.NewClient(pool)
	s := &server{pool: pool, client: client, live: throttle(client.LiveStats), past: throttle(historyReader(client))}

	reg := prometheus.NewRegistry()
	requests := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "jobqueue_http_request_seconds", Help: "HTTP requests by route and status.",
	}, []string{"route", "status"})
	reg.MustRegister(requests, metrics.NewStatsCollector(s.client.Stats))

	mux := http.NewServeMux()
	v1 := func(pattern string, h func(*http.Request) (int, any, error)) {
		mux.Handle(pattern, requireToken(token, endpoint(h)))
	}
	v1("POST /v1/jobs", s.enqueue)
	v1("POST /v1/jobs/batch", s.enqueueBatch)
	v1("GET /v1/jobs", s.listJobs)
	v1("GET /v1/jobs/{id}", s.jobAction(s.client.Get))
	v1("POST /v1/jobs/{id}/retry", s.jobAction(s.client.Retry))
	v1("POST /v1/jobs/{id}/cancel", s.jobAction(s.client.Cancel))
	v1("POST /v1/jobs/retry-dead", s.retryDead)
	v1("GET /v1/stats", s.stats)
	v1("GET /v1/overview", s.overview)
	v1("GET /v1/schedules", s.listSchedules)
	v1("GET /v1/schedules/{name}", s.getSchedule)
	v1("PUT /v1/schedules/{name}", s.putSchedule)
	v1("DELETE /v1/schedules/{name}", s.deleteSchedule)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", s.ready)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))

	dashboard(mux)

	// Browsers let any website post to an API on localhost or an intranet. This
	// refuses that by the headers browsers add; other clients do not send them.
	sameOrigin := http.NewCrossOriginProtection()
	sameOrigin.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, &apiError{http.StatusForbidden, "cross_origin", "writes from another website are refused"})
	}))
	return observe(requests, sameOrigin.Handler(jsonMuxErrors(mux)))
}

// apiError is an error whose message is safe to show to the caller.
type apiError struct {
	status  int
	code    string
	message string
}

func (e *apiError) Error() string { return e.message }

func invalid(format string, args ...any) error {
	return &apiError{http.StatusBadRequest, "invalid", fmt.Sprintf(format, args...)}
}

// endpoint adapts a handler that returns a status and body, or an error.
func endpoint(h func(*http.Request) (int, any, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), dbTimeout)
		defer cancel()
		r = r.WithContext(ctx)
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		status, body, err := h(r)
		if err != nil {
			e := toAPIError(err)
			if e.status >= 500 {
				slog.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
			}
			writeError(w, e)
			return
		}
		if body == nil {
			w.WriteHeader(status)
			return
		}
		writeJSON(w, status, body)
	})
}

func toAPIError(err error) *apiError {
	if e, ok := errors.AsType[*apiError](err); ok {
		return e
	}
	switch {
	case errors.Is(err, queue.ErrInvalid):
		return &apiError{http.StatusBadRequest, "invalid", err.Error()}
	case errors.Is(err, queue.ErrNotFound):
		return &apiError{http.StatusNotFound, "not_found", "not found"}
	case errors.Is(err, queue.ErrInvalidState):
		return &apiError{http.StatusConflict, "invalid_state", err.Error()}
	case databaseDown(err):
		return &apiError{http.StatusServiceUnavailable, "unavailable", "database unavailable, try again"}
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && strings.HasPrefix(pg.Code, "22") {
		// Class 22 is bad data, for example a NUL character, which JSON allows
		// and Postgres text does not.
		return &apiError{http.StatusBadRequest, "invalid", "the database cannot store a value in this request"}
	}
	return &apiError{http.StatusInternalServerError, "internal", "internal error"}
}

func databaseDown(err error) bool {
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
		// Connection failure, too many connections, server shutting down.
		class := pg.Code[:min(2, len(pg.Code))]
		return class == "08" || class == "53" || class == "57"
	}
	if _, ok := errors.AsType[net.Error](err); ok { // includes context.DeadlineExceeded
		return true
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return true
	}
	return pgconn.SafeToRetry(err) || errors.Is(err, pgconn.ErrConnClosed) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) || errors.Is(err, context.Canceled)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	b, err := json.Marshal(body)
	if err != nil {
		slog.Error("encode response", "error", err)
		status, b = http.StatusInternalServerError, []byte(`{"error":{"code":"internal","message":"internal error"}}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	w.Write(append(b, '\n'))
}

func writeError(w http.ResponseWriter, e *apiError) {
	type detail struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	writeJSON(w, e.status, map[string]detail{"error": {e.code, e.message}})
}

func requireToken(token string, next http.Handler) http.Handler {
	if token == "" {
		return next
	}
	// Comparing hashes keeps the time independent of the token's length too.
	want := sha256.Sum256([]byte(token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, given, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		got := sha256.Sum256([]byte(given))
		if subtle.ConstantTimeCompare(got[:], want[:]) != 1 || !strings.EqualFold(scheme, "Bearer") {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, &apiError{http.StatusUnauthorized, "unauthorized", "missing or wrong bearer token"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

// jsonMuxErrors gives the mux's own 404 and 405 answers the API's error shape.
func jsonMuxErrors(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h, pattern := mux.Handler(r)
		if pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		probe := &discardWriter{header: w.Header()} // keeps Allow
		h.ServeHTTP(probe, r)
		if probe.status == http.StatusMethodNotAllowed {
			writeError(w, &apiError{probe.status, "method_not_allowed", "method not allowed"})
			return
		}
		writeError(w, &apiError{http.StatusNotFound, "not_found", "no such route"})
	})
}

type discardWriter struct {
	header http.Header
	status int
}

func (d *discardWriter) Header() http.Header         { return d.header }
func (d *discardWriter) Write(b []byte) (int, error) { return len(b), nil }
func (d *discardWriter) WriteHeader(status int)      { d.status = status }

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func observe(h *prometheus.HistogramVec, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		// The pattern, not the path: paths hold ids and would never stop
		// making new series.
		route := r.Pattern
		if route == "" {
			route = "none"
		}
		h.WithLabelValues(route, strconv.Itoa(sw.status)).Observe(time.Since(start).Seconds())
	})
}

func (s *server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.pool.Ping(ctx); err != nil {
		slog.Warn("not ready", "error", err)
		writeError(w, &apiError{http.StatusServiceUnavailable, "unavailable", "database unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}
