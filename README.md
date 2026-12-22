# job-queue

A distributed job queue in Go on PostgreSQL. Any number of API servers and worker
processes, on any number of machines, coordinate only through the database.

- **No lost jobs:** a worker can be killed at any instant; its jobs are leased, and
  go to another worker when the lease runs out (or to the
  dead-letter state, if they have used up their attempts)
- **No double effects:** a handler can commit its database writes and the job's
  completion in one transaction, fenced so that a stale worker's write rolls back
- **Priorities, delayed jobs, cron schedules, idempotent enqueue**
- **Retries** with exponential backoff and jitter, then a **dead-letter** state that
  can be inspected and retried
- **Graceful shutdown** that hands unfinished jobs back
- HTTP API, Prometheus metrics, Docker Compose stack, CI

The queue is written here on `FOR UPDATE SKIP LOCKED`, not wrapped around an
existing queue library. [DESIGN.md](DESIGN.md) explains how it works and why.

## Results

### Killing workers under load

`cmd/chaos` runs 50,000 jobs through 6 worker processes while it kills random
workers with `SIGKILL` and freezes others with `SIGSTOP` for twice the lease, so
that they wake up and try to finish jobs someone else now owns. Each job adds an
amount to an account. The database is then checked for lost and repeated work.

| | completion in the job's transaction | baseline: effect first, then completion |
|---|---|---|
| Workers killed / frozen | 40 / 9 | 41 / 9 |
| Running jobs cut off by kills | 353 | 373 |
| Jobs delivered again | 410 | 435 |
| Jobs completed | 50,000 of 50,000 | 50,000 of 50,000 |
| **Jobs applied twice** | **0** | **8** |
| Account balances | exact | wrong in 8 accounts |

Neither mode loses a job. The baseline is what a queue gives any handler whose
effects are outside the queue's database: at-least-once delivery. How many repeats
it shows depends on where the kills land and varies from run to run.

### Speed

Medians of 3 runs, with the lowest and highest in brackets. The load generator,
the workers and Postgres 16 share one 4-core cloud VM, with `fsync` and
`synchronous_commit` on.

| | jobs per second |
|---|---|
| Enqueue, 16 clients, one job per call | 9,285 (9,266 to 10,496) |
| Enqueue, 4 clients, batches of 1,000 | 153,308 (151,897 to 155,789) |
| Run no-op jobs, 1 worker process, concurrency 1 | 1,393 (1,326 to 1,444) |
| Run no-op jobs, 1 worker process, concurrency 50 | 13,409 (11,970 to 14,010) |
| The same, each job completed in its own transaction (`CompleteTx`) | x |
| Run no-op jobs, 4 worker processes, concurrency 25 | 12,884 (12,379 to 12,921) |

More processes add little here, because everything shares the same four cores.
Plain completions are written in batches. A transactional one is a commit of its own,
which is the price of the exactly-once effect.

Time from when a job was due to be sent until its completion began to be written,
at a fixed arrival rate:

| arrivals | p50 | p99 | max |
|---|---|---|---|
| 100/s | 3.2 ms (3.1 to 3.3) | 6.0 ms (5.9 to 6.7) | 8.5 ms (6.4 to 9.1) |
| 500/s | 1.9 ms (1.8 to 1.9) | 5.7 ms (4.2 to 6.3) | 9.0 ms (7.6 to 10.3) |
| 1,000/s | 1.8 ms (1.8 to 1.8) | 6.3 ms (5.5 to 8.8) | 14.3 ms (12.0 to 21.2) |

Each run is 3 seconds, so one hiccup on a shared VM moves the p99. An earlier round
(commit fa35355) had single runs with a p99 of up to 68 ms.

`SKIP LOCKED` against plain `FOR UPDATE`, in a minimal claim loop with 16 workers that
differs in nothing else: 16,786 jobs/s against 6,924 (2.4x). With plain
`FOR UPDATE`, workers queue up behind each other for the same rows.

The raw output is in [results/](results). To reproduce:

```bash
make chaos DB=postgres://...    # 2 minutes; uses its own schema
bin/bench -database postgres://... -drain-jobs 100000 -out results/bench.json    # 4 minutes
```

### A bug the benchmark found

Every test was green when the first benchmark run failed: thousands of jobs had run
twice with no faults injected. Two causes:

1. With statistics from a moment when nothing was running, Postgres planned the
   result write as a comparison of every running job with every result: 4.4 s for
   1,000 results ([plans](results/stale-statistics.txt)). Leases expired meanwhile.
   Forcing one index lookup per result brought it to 14 ms.
2. Nothing limited how many finished jobs could wait for that write. Workers now
   stop claiming when too many are waiting.

Both have regression tests that fail on the old code.

## Quick start

```bash
docker compose up --build    # Postgres, API on :8080, 3 workers
```

or, with Go 1.27 and a Postgres of your own:

```bash
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
go build -o bin/ ./cmd/jobqueue
bin/jobqueue migrate
bin/jobqueue serve     # in a second terminal: bin/jobqueue worker
```

```bash
curl -s localhost:8080/v1/jobs -d '{"kind":"noop","priority":5}'
curl -s localhost:8080/v1/jobs -H 'Idempotency-Key: order-1001' -d '{"kind":"noop"}'
curl -s 'localhost:8080/v1/jobs?state=dead'
curl -s localhost:8080/v1/stats
```

The binary's worker knows three demo kinds: `noop`, `sleep` and `fail`. Real
workers use the package:

```go
w := queue.NewWorker(pool, queue.WorkerConfig{Concurrency: 20})

w.Handle("credit", func(ctx context.Context, job *queue.Job) error {
    var p Credit
    if err := json.Unmarshal(job.Payload, &p); err != nil {
        return queue.Permanent(err) // retrying cannot help
    }
    return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
        if _, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance + $1 WHERE id = $2`, p.Amount, p.Account); err != nil {
            return err
        }
        return job.CompleteTx(ctx, tx) // both commit, or neither does
    })
})

err := w.Run(ctx) // until ctx is cancelled, then drains
```

## HTTP API

| Method | Path | |
|---|---|---|
| POST | `/v1/jobs` | enqueue; 201, or 200 if the idempotency key is known |
| POST | `/v1/jobs/batch` | up to 1,000 at once |
| GET | `/v1/jobs`, `/v1/jobs/{id}` | list by `queue` and `state`, or get one |
| POST | `/v1/jobs/{id}/retry` | dead or cancelled jobs |
| POST | `/v1/jobs/{id}/cancel` | jobs that are waiting, scheduled or between retries |
| GET | `/v1/stats` | counts and oldest due job by queue |
| GET, PUT, DELETE | `/v1/schedules`, `/v1/schedules/{name}` | cron schedules (UTC) |
| GET | `/healthz`, `/readyz`, `/metrics` | |

Set `API_TOKEN` to require a bearer token on `/v1`.

## Tests

```bash
TEST_DATABASE_URL=postgres://... go test -race ./...
```

`queue/` and `internal/` hold the unit and integration tests, against a real
Postgres. [evals/](evals) holds 18 black-box acceptance tests written from the
design without looking at the code: killed and frozen processes, dropped
connections, racing producers, jobs that crash their worker. A test that could not
cause its fault fails instead of passing.

## Limits

- Exactly-once holds for effects in the same database only. Anything else, such as
  sending an email, is at-least-once and needs its own idempotency key.
- A worker stops claiming once handlers have left four times `Concurrency`
  transactions open after `CompleteTx`, and only reports it at shutdown.
- Postgres is the single point of failure and the throughput ceiling.
- All of this was tested on one machine: several processes, but no real network
  partitions between hosts.
- Priorities are strict, so a steady stream of urgent jobs can starve the rest.
- `/v1/stats` and `/metrics` on the API read the whole jobs table. Prune finished jobs
  (`Client.Prune` in the Go package) and scrape slowly.
- An attempt is spent when a job is claimed. A job whose worker keeps dying ends up
  dead even if its handler never got to run. It is kept and can be retried.
- Each worker process uses up to 4 connections beyond the application's pool. If
  handlers cannot get a connection they fail and use up attempts, so size
  `max_connections` for it, and `max_attempts` for the longest outage to ride out.
