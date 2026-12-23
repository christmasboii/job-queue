# job-queue

Read DESIGN.md first; `queue/api.go` is the public contract.

- Tests need Postgres: `TEST_DATABASE_URL=postgres://... go test -race -p 1 -parallel 2 ./...`. Each test makes its own schema.
- Every worker write must be fenced by `id`, `state='running'` and `attempt`.
- Use the database clock for leases, never the worker's.
- README numbers must come from a committed file under `results/`.

## Lessons

Mistakes made here, and what fixed them.

- **A plan that was right in tests was quadratic under load.** With statistics from a moment when nothing was running, a join of results to jobs compared every running job with every result: 4.4 s for 1,000 results instead of 14 ms, so leases expired and jobs ran twice. Use `CROSS JOIN LATERAL` to force one lookup per row, and test with stale statistics.
- **No backpressure.** Handlers faster than result writes piled up 13,876 unwritten results. Claims now stop at `maxHeld`.
- **Only the benchmark found both.** Every unit test, eval and crash test was green. Benchmarks must also check correctness (no job may run twice in a run without faults).
- **The first claim query locked rows at every priority**, because the planner sorted after the join. Sort before the join as well.
- **Shutdown during a database outage hung**: the result loop checked for shutdown only when it had nothing to write.
- **The crash test once passed while proving nothing**: no kill had hit a running job. Fault tests must fail when the fault did not happen.
- **A deadlock test passed with the fix removed**: 200 keys were too few, 2,000 catch it. Break the code to check a new test.
- **A test that fails must still clean up.** One leaked transactions and hung for five minutes instead of failing.
- **Parent-death signals follow the thread** that started the child, not the process. `internal/proc` pins it.
- **Workers use up to 4 connections each on top of the application's pool.** Running two crash tests at once ran the server out of connections.
- **Shutdown hung on a transaction a handler forgot to close**, found by the separate verifier. Every wait during shutdown needs a deadline. The judge then found a second way in: result writes failing while heartbeats succeed.
- **`make X DB=...` was ignored when `DATABASE_URL` was exported** (`?=` keeps the environment's value). Dangerous for targets that drop a schema.
- **Tests with leases of 100 to 300 ms failed on a busy machine.** Expire leases with SQL, or give them a second.
- **A host that vanishes is not a connection that closes.** Tests that closed sockets were green while a silent failover stopped claims for 10 to 12 s. Test with packets dropped (`cmd/cluster`).
- **pgx holds a pool slot for up to 15 s after a statement times out.** Small pools need `forgetDeadHosts`.
- **Every statement in a background loop needs a deadline**, including the reaper, scheduler and LISTEN.
- **`pg_rewind` starts the server with the config file, not the command line**, so `wal_keep_size` must be in a file or the WAL it needs is recycled.
- **The dashboard looked broken after one slow answer**: its pause between polls could exceed its own "stale" limit. Keep any backoff below the staleness limit.
- **A retry test passed with the notification removed**, because busy workers claim again anyway. Test wakeups on an idle worker with a one-hour poll interval.
- **Grouping by a computed time bucket cost 505 ms instead of 210 ms**: Postgres expected 986,000 groups. Two plain queries are faster.
- **Tests passed here and failed in CI with "too many clients"**: this server allowed 200 connections, a stock one 100. `-parallel 4` then passed once and failed on the next run of the same commit, because which tests overlap is chance. Add up the peaks of the greediest tests (34 + 32 of 100) instead of trusting one green run. Hence `-p 1 -parallel 2`.
- **"All checks passed" was reported before main's own run had finished**, and it failed. A green branch is not a green main: wait for the run on main.
- **The first recovery figure flattered us.** "First job completed after failover" was a job already running when the primary died, and the slow engine scored the same 4.3 s. Before publishing a figure, check that the broken version gets a worse one.
- **A worker stopped by leaked transactions said nothing until shutdown.** Anything that can stop a worker must be reported while it happens.
