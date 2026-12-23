# job-queue

A distributed job queue in Go on PostgreSQL. Any number of API servers and worker
processes, on any number of machines, coordinate only through the database.

[![ci](https://github.com/christmasboii/job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/christmasboii/job-queue/actions/workflows/ci.yml)

![Dashboard](docs/dashboard.png)
*The dashboard, with demo jobs.*

- **No lost jobs:** a worker can be killed at any instant; its jobs are leased, and
  go to another worker when the lease runs out (or to the
  dead-letter state, if they have used up their attempts)
- **No double effects:** a handler can commit its database writes and the job's
  completion in one transaction, fenced so that a stale worker's write rolls back
- **Survives network cuts and losing the database server:** workers and producers
  move to a promoted standby by themselves, tested with real containers
- **Priorities, delayed jobs, cron schedules, idempotent enqueue**
- **Retries** with exponential backoff and jitter, then a **dead-letter** state that
  can be inspected and retried
- **Graceful shutdown** that hands unfinished jobs back
- **Live dashboard:** queues, throughput, dead jobs with their errors, retry one or all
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
| Running jobs cut off by kills | 320 | 332 |
| Jobs delivered again | 390 | 377 |
| Jobs completed | 50,000 of 50,000 | 50,000 of 50,000 |
| **Jobs applied twice** | **0** | **4** |
| Account balances | exact | wrong in 4 accounts |

Neither mode loses a job. The baseline is what a queue gives any handler whose
effects are outside the queue's database: at-least-once delivery. How many repeats
it shows depends on where the kills land and varies from run to run.

### Cutting the network and losing the database server

`cmd/cluster` runs the queue as Docker containers, each with its own network stack,
and pushes 12,000 jobs through 6 workers with a 3 s lease.

**Partitions.** Random workers are cut off from the database without a sign: packets
vanish and nothing is reset. Their handlers ignore the lost lease and keep trying to
commit. In 9 partitions and 5 kills, other workers took the jobs over (median 3.6 s
after the cut, 10.7 s at most, where a cut-off transaction still held the row), 62 late transactions were refused after healing, and no job was lost
or applied twice.

**Failover.** The primary vanishes under load and its standby is promoted. Workers and
producers move over by themselves, using a URL with both hosts.

| | synchronous standby | baseline: asynchronous standby |
|---|---|---|
| **Acknowledged jobs lost** | **0** of 12,000 | **12** of 12,000 |
| Jobs applied twice | 0 | 0 |
| All workers claiming again after the primary's death | 5.6 s | 5.6 s |
| of which the chosen delay before promoting | 3.0 s | 3.0 s |

Replication was given a lag of 50 ms in both columns. What the baseline loses depends
on that lag and varies from run to run. The old primary comes back as a read-only
standby with the same jobs, effects and balances as the new one.

### Speed

Medians of 3 runs, with the lowest and highest in brackets. The load generator,
the workers and Postgres 16 share one 4-core cloud VM, with `fsync` and
`synchronous_commit` on.

| | jobs per second |
|---|---|
| Enqueue, 16 clients, one job per call | 9,402 (9,254 to 9,813) |
| Enqueue, 4 clients, batches of 1,000 | 213,723 (209,870 to 221,748) |
| Run no-op jobs, 1 worker process, concurrency 1 | 1,068 (990 to 1,070) |
| Run no-op jobs, 1 worker process, concurrency 50 | 15,004 (14,771 to 16,996) |
| The same, each job completed in its own transaction (`CompleteTx`) | 8,061 (7,380 to 8,128) |
| Run no-op jobs, 4 worker processes, concurrency 25 | 18,057 (17,477 to 20,128) |

More processes add little here, because everything shares the same four cores.
Plain completions are written in batches and are at-least-once. A transactional one is a commit of its own,
which is the price of the exactly-once effect.

Time from when a job was due to be sent until its completion began to be written,
at a fixed arrival rate:

| arrivals | p50 | p99 | max |
|---|---|---|---|
| 100/s | 2.9 ms (2.8 to 2.9) | 4.9 ms (4.4 to 6.0) | 6.9 ms (6.5 to 9.6) |
| 500/s | 2.3 ms (2.2 to 2.3) | 6.2 ms (4.6 to 20.5) | 12.0 ms (11.9 to 34.0) |
| 1,000/s | 2.0 ms (1.9 to 2.0) | 5.1 ms (5.0 to 5.7) | 11.4 ms (9.1 to 13.4) |

Each run is 3 seconds, so one hiccup on a shared VM moves the p99. An earlier round
(commit fa35355) had single runs with a p99 of up to 68 ms.

`SKIP LOCKED` against plain `FOR UPDATE`, in a minimal claim loop with 16 workers that
differs in nothing else: 20,552 jobs/s against 8,352 (2.5x). With plain
`FOR UPDATE`, workers queue up behind each other for the same rows.

The raw output is in [results/](results). To reproduce:

```bash
make chaos DB=postgres://...    # 2 minutes; uses its own schema
make cluster                    # 4 minutes; needs Docker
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

The failover test found another: no job was lost, but a server that vanishes does not
close its connections, and several waits had no deadline. Time from the standby's
promotion until workers claimed again, in the same test:

| | median worker | slowest worker |
|---|---|---|
| Before, engine of commit 47c120c ([run](results/cluster-failover-before-fix.json)) | 10.3 s | 12.5 s |
| After ([run](results/cluster-failover-sync.json)) | 2.4 s | 2.5 s |

## Quick start

```bash
docker compose up --build    # Postgres, 3 workers, API and dashboard on http://localhost:8080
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
| POST | `/v1/jobs/retry-dead` | up to `limit` dead jobs, by `queue` and `kind` |
| POST | `/v1/jobs/{id}/cancel` | jobs that are waiting, scheduled or between retries |
| GET | `/v1/stats` | counts and oldest due job by queue |
| GET, PUT, DELETE | `/v1/schedules`, `/v1/schedules/{name}` | cron schedules (UTC) |
| GET | `/`, `/v1/overview` | dashboard, and what it shows |
| GET | `/healthz`, `/readyz`, `/metrics` | |

Set `API_TOKEN` to require a bearer token on `/v1`. The dashboard asks for it and keeps
it in the tab's sessionStorage. Writes from other websites are refused.

## Tests

```bash
TEST_DATABASE_URL=postgres://... go test -race -p 1 -parallel 4 ./...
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
  transactions open after `CompleteTx`. It reports them to `OnError`.
- Postgres is the throughput ceiling, and a single point of failure unless you run a
  standby. Losing the server without losing jobs needs a synchronous standby, and
  something outside this project that makes sure the old primary is dead before
  promoting. `cmd/cluster` does that by hand.
- Partitions and failover were tested between containers on one machine, which share a
  clock and a kernel. Nothing was tested across real hosts.
- Priorities are strict, so a steady stream of urgent jobs can starve the rest.
- `/v1/stats` and `/metrics` on the API read the whole jobs table. Run workers with
  `-prune-after 24h` and scrape slowly. The dashboard limits how
  often it counts the whole table, but filtering jobs by a rare queue or state scans it.
- An attempt is spent when a job is claimed. A job whose worker keeps dying ends up
  dead even if its handler never got to run. It is kept and can be retried.
- Each worker process uses up to 4 connections beyond the application's pool. If
  handlers cannot get a connection they fail and use up attempts, so size
  `max_connections` for it, and `max_attempts` for the longest outage to ride out.
