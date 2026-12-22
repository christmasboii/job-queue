# Design

A job queue where any number of API servers and worker processes, on any number
of machines, coordinate only through PostgreSQL.

## Guarantees

1. **No lost jobs.** `Enqueue` returns only after commit. From then on the job is
   in exactly one state, and a crash of any worker at any point leaves it either
   finished or claimable again.
2. **At-least-once delivery.** A worker that dies (or hangs) after doing the work
   but before reporting it causes a second delivery. No queue can avoid this for
   arbitrary side effects.
3. **Exactly-once effect for effects in the same database.** A handler can write
   its effects and complete the job in one transaction (`Job.CompleteTx`). The
   completion is fenced by the attempt number, so a stale worker's whole
   transaction rolls back.
4. **Idempotent enqueue.** The same `(queue, idempotency_key)` yields one job.

Not guaranteed: ordering (priority is best effort across workers, and a steady
stream of high priority work can starve low priority work), or survival of data
Postgres itself loses.

## States

    available --claim--> running --complete--> completed
        ^                  |  |---cancel error / attempts used up--> dead
        |--retry w/ backoff|                                          |
        |---------------------- manual retry -------------------------|
    available --cancel--> cancelled

A scheduled job is `available` with `run_at` in the future; there is no promoter.

## Claim

One statement: `SELECT ... FOR UPDATE SKIP LOCKED LIMIT n` in a CTE ordered by
`priority DESC, run_at, id`, then `UPDATE ... SET state='running',
attempt=attempt+1, lease_expires_at=now()+lease`. A partial index covers
available rows only, so finished history does not slow claims.

## Leases and fencing

The database clock (`now()`) is the only clock. Workers extend leases on a
heartbeat (lease/3), one statement for all of a worker's jobs. If a heartbeat
finds that a job is no longer ours, that handler's context is cancelled. A reaper
in every worker process returns expired `running` jobs to `available` (with
backoff) or to `dead` when attempts are used up, so a job that kills its worker
every time cannot loop forever. Every write by a worker has
`WHERE id=$1 AND state='running' AND attempt=$2`; zero rows means `ErrLeaseLost`.

## Retries

Full-range exponential backoff with jitter: `min(max, base*2^(attempt-1))`,
multiplied by a random factor in [0.5, 1.0]. `Permanent(err)` skips to dead.
A panic in a handler is an ordinary failure.

## Wakeups

Enqueue may `pg_notify`; workers LISTEN on one connection and also poll, so a
missed notification costs latency and never correctness.

## Recurring jobs

`schedules` rows hold a cron spec (UTC) and `next_run_at`. Every worker process
runs the scheduler loop; `FOR UPDATE SKIP LOCKED` and enqueue-plus-advance in one
transaction mean each tick fires once. Ticks missed while everything was down
collapse into one run.
