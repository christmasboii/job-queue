// Package queue is a distributed job queue on PostgreSQL. See DESIGN.md.
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type State string

const (
	StateAvailable State = "available"
	StateRunning   State = "running"
	StateCompleted State = "completed"
	StateDead      State = "dead"
	StateCancelled State = "cancelled"
)

const (
	DefaultQueue       = "default"
	DefaultMaxAttempts = 5
)

var (
	ErrNotFound     = errors.New("queue: job not found")
	ErrLeaseLost    = errors.New("queue: lease lost, job belongs to another attempt")
	ErrInvalidState = errors.New("queue: job is not in a state that allows this")
	ErrInvalid      = errors.New("queue: invalid argument")
)

// EnqueueParams describes a job. Kind is required; zero values elsewhere mean
// defaults.
type EnqueueParams struct {
	Queue          string          `json:"queue,omitempty"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload,omitempty"`  // default {}
	Priority       int16           `json:"priority,omitempty"` // higher runs first
	RunAt          time.Time       `json:"run_at,omitzero"`    // zero = now
	MaxAttempts    int             `json:"max_attempts,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
}

// JobRow is a job as stored.
type JobRow struct {
	ID             int64           `json:"id"`
	Queue          string          `json:"queue"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int16           `json:"priority"`
	State          State           `json:"state"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	RunAt          time.Time       `json:"run_at"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
	WorkerID       *string         `json:"worker_id,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`  // latest attempt
	FinishedAt     *time.Time      `json:"finished_at,omitempty"` // completed, dead or cancelled
}

// EnqueueResult reports the stored job. Duplicate is true when the idempotency
// key matched an existing job, which is then returned unchanged.
type EnqueueResult struct {
	Job       JobRow `json:"job"`
	Duplicate bool   `json:"duplicate"`
}

type Schedule struct {
	Name        string          `json:"name"`
	Cron        string          `json:"cron"` // five fields or @every, UTC
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int16           `json:"priority"`
	MaxAttempts int             `json:"max_attempts"`
	NextRunAt   time.Time       `json:"next_run_at"`
}

// QueueStats is one queue's counts plus the age of its oldest due job.
type QueueStats struct {
	Queue            string          `json:"queue"`
	Counts           map[State]int64 `json:"counts"`
	Scheduled        int64           `json:"scheduled"` // available with run_at in the future
	OldestDueSeconds float64         `json:"oldest_due_seconds"`
}

// Handler does one job. nil completes it (unless CompleteTx already did), an
// error retries it with backoff, Permanent(err) sends it straight to dead.
type Handler func(ctx context.Context, job *Job) error

// Metrics receives worker events. Implementations must be safe for concurrent use.
type Metrics interface {
	// JobFinished: outcome is completed, retried, dead or lease_lost.
	JobFinished(queue, kind, outcome string, run time.Duration)
	// JobClaimed: wait is claim time minus run_at.
	JobClaimed(queue, kind string, wait time.Duration)
	// JobsReaped: expired leases recovered, by where the job went.
	JobsReaped(toAvailable, toDead int)
}

// WorkerConfig: zero values mean the defaults noted.
type WorkerConfig struct {
	ID           string        // default hostname-pid-random
	Queues       []string      // default {"default"}
	Concurrency  int           // default 10
	Lease        time.Duration // default 30s; heartbeats every Lease/3
	PollInterval time.Duration // default 500ms
	ReapInterval time.Duration // default Lease/2, at most 5s
	BackoffBase  time.Duration // default 1s
	BackoffMax   time.Duration // default 5m
	// DrainTimeout is how long Run waits for running handlers after its context
	// is cancelled, before cancelling them and releasing their jobs. Default 20s.
	DrainTimeout time.Duration
	Metrics      Metrics // default none
	// OnError receives background errors (database unreachable etc). Default slog.
	OnError func(error)
}

// Tx is the transaction type used by the *Tx methods.
type Tx = pgx.Tx

/* Signatures implemented in the rest of the package:

func Migrate(ctx, pool *pgxpool.Pool) error                         // idempotent, safe to run concurrently (advisory lock)
func NewClient(pool *pgxpool.Pool) *Client
func (c *Client) Enqueue(ctx, p EnqueueParams) (EnqueueResult, error)
func (c *Client) EnqueueTx(ctx, tx Tx, p EnqueueParams) (EnqueueResult, error)   // outbox-style: job exists iff tx commits
func (c *Client) EnqueueBatch(ctx, ps []EnqueueParams) ([]EnqueueResult, error)  // one tx, same order as input; duplicates inside the batch handled
func (c *Client) Get(ctx, id int64) (JobRow, error)
func (c *Client) List(ctx, f ListFilter) ([]JobRow, error)          // ListFilter{Queue string; State State; BeforeID int64; Limit int}, newest first
func (c *Client) Retry(ctx, id int64) (JobRow, error)               // dead or cancelled -> available, attempt keeps rising, max_attempts = attempt + original allowance
func (c *Client) Cancel(ctx, id int64) (JobRow, error)              // available only, else ErrInvalidState
func (c *Client) Stats(ctx) ([]QueueStats, error)
func (c *Client) Prune(ctx, olderThan time.Duration, limit int) (int64, error)   // completed and cancelled only, never dead
func (c *Client) UpsertSchedule(ctx, s Schedule) (Schedule, error)
func (c *Client) DeleteSchedule(ctx, name string) error
func (c *Client) ListSchedules(ctx) ([]Schedule, error)

func NewWorker(pool *pgxpool.Pool, cfg WorkerConfig) *Worker
func (w *Worker) Handle(kind string, h Handler)                     // before Run
func (w *Worker) Run(ctx) error                                     // blocks; nil after clean shutdown. Survives database outages.
func Permanent(err error) error

type Job struct { JobRow; ... }
func (j *Job) CompleteTx(ctx, tx Tx) error                          // ErrLeaseLost if fenced; caller must then roll back

A job whose kind has no handler in this worker is never claimed by it.
*/
