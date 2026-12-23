# Design

A job queue where any number of API servers and worker processes, on any number
of machines, coordinate only through PostgreSQL.

## Guarantees

1. **No lost jobs.** `Enqueue` returns only after commit. From then on the job is
   in exactly one state, and a crash of any worker at any point leaves it either
   finished, claimable again, or `dead` if it has used up its attempts. An attempt
   is spent by the claim, whether or not the handler got to run.
2. **At-least-once delivery.** A worker that dies (or hangs) after doing the work
   but before reporting it causes a second delivery. No queue can avoid this for
   arbitrary side effects.
3. **Exactly-once effect for effects in the same database.** A handler can write
   its effects and complete the job in one transaction (`Job.CompleteTx`). The
   completion is fenced by the attempt number, so a stale worker's whole
   transaction rolls back.
4. **Idempotent enqueue.** The same `(queue, idempotency_key)` yields one job. While
   an `EnqueueTx` with a key is uncommitted, others using that key wait for it.

Not guaranteed: ordering (priority is best effort across workers, and a steady
stream of high priority work can starve low priority work), or survival of data
Postgres itself loses.

## States

    available --claim--> running --complete--> completed
        ^                  |  |---cancel error / attempts used up--> dead
        |--retry w/ backoff|                                          |
        |---------------------- manual retry -------------------------|
    available --cancel--> cancelled --manual retry--> available

A scheduled job is `available` with `run_at` in the future; there is no promoter.

## Claim

One statement picks rows with `FOR UPDATE SKIP LOCKED` and marks them `running`
with `attempt=attempt+1` and a lease. Concurrent claimers step over each other's
rows instead of waiting for them.

Order is priority across all of a worker's queues, then `run_at, id` within a
queue. Queues tied on priority are taken in random order. The query steps through
each queue's distinct priorities with a partial index on available rows, so
neither finished history nor jobs scheduled for later slow it down.

A due backlog of a kind the worker has no handler for, in a queue it serves, is
scanned on every claim. Give such jobs their own queue.

## Leases and fencing

The database clock (`now()`) decides when a lease has expired. Workers renew
leases every lease/3, in one statement for all their jobs. A handler's context is
cancelled when a heartbeat finds that its job was lost, or when the worker cannot
renew in time, counted on the local monotonic clock from before the last
successful renewal was sent.

A reaper in every worker process returns expired `running` jobs to `available`
(with backoff), or to `dead` when attempts are used up, so a job that kills its
worker every time cannot loop forever.

Every write by a worker about its own attempt has `WHERE id=$1 AND state='running' AND attempt=$2`.
`attempt` only ever rises, manual retry included, so it works as a fencing token.
A `CompleteTx` that matches no row means the attempt is stale.

Heartbeats, result writes and the reaper skip locked rows. A handler's
transaction that is still open after `CompleteTx` holds its job's row lock, and
waiting for it would cost the worker's other jobs their leases. The other side of
this: if a worker's host vanishes while such a transaction is open, the job waits
until Postgres notices the dead connection, by default after two hours. Set
`tcp_keepalives_idle`, `tcp_user_timeout` and `idle_in_transaction_session_timeout` on
the server to limit that; `docker-compose.yml` has an example.

## Results

Completions and failures are written in batches: at once when idle, and whatever
arrives during a write goes into the next one. When the database is down they are
retried until it answers. A worker holds at most four times `Concurrency` jobs,
running or waiting for their result to be written, and stops claiming beyond that:
every unwritten result is a job that runs again if the worker dies.

## Connections

Each worker process opens up to four connections of its own (claims, heartbeats,
results, LISTEN), so handlers that use up the application's pool cannot cost it
its leases. Those connections pin planner settings, because a plan cached while
the table was empty would otherwise be kept after a backlog has built up.

A database host can vanish without closing its connections. Every statement of the
worker therefore has a deadline, a quiet LISTEN connection is pinged every lease/3, and
a connection that timed out is dropped at once instead of after pgx's 15 seconds. Each
host gets `connect_timeout` from the URL, or 5 s.

## Failover

List all servers and ask for the writable one:
`postgres://app@db1,db2/app?target_session_attrs=read-write&connect_timeout=2`. Use
`synchronous_standby_names`: with asynchronous replication a failover can lose jobs that
`Enqueue` acknowledged. Give your own calls deadlines too. In the application's pool a
connection that timed out can hold its place for up to 15 s, so leave some headroom.

## Dashboard

Live counts come from the partial indexes, so they do not grow with history. Completed
counts and throughput need a full scan, so all viewers of a process share one result,
which is read again only after 50 times as long as it took, at most a minute. The job
lists are read on every poll. Bulk retry
takes the jobs that died first, so jobs that die again at once cannot keep the others
from their turn.

## Shutdown

Stop claiming, wait up to `DrainTimeout`, cancel what is left, release it. A job
locked by a transaction its handler forgot is given one more lease, then left to
the reapers of other workers. A release raises `max_attempts` by one, so deploys do
not use up a job's attempts.

## Retries

Exponential backoff with jitter: `min(max, base*2^(attempt-1))`,
multiplied by a random factor in [0.5, 1.0]. `Permanent(err)` skips to dead.
A panic in a handler is an ordinary failure.

## Wakeups

Enqueue sends `pg_notify`, merged when there are many, because Postgres serialises
the commits of notifying transactions. Workers LISTEN on one connection and also
poll, so a missed notification costs latency and never correctness.

## Recurring jobs

`schedules` rows hold a cron spec (UTC) and `next_run_at`. Every worker process
runs the scheduler loop; `FOR UPDATE SKIP LOCKED` and enqueue-plus-advance in one
transaction mean each tick fires once. Ticks missed while everything was down
collapse into one run. Saving a schedule again with the same cron spec keeps its
next tick, so a deploy does not postpone it.
