# Acceptance evals

Black-box evals written from `DESIGN.md` and `queue/api.go`, not from the implementation.

    TEST_DATABASE_URL=postgres://... go test -race -v ./evals

They skip without `TEST_DATABASE_URL`, unless `CI=true`. Each eval uses its own schema and drops it.
Worker processes are this test binary started again. An eval that could not cause the fault it is about fails as inconclusive.

| Eval | Guarantee |
| --- | --- |
| NoJobLostWhenWorkersAreKilled | SIGKILL of worker processes during load: every acknowledged job completes, with one effect by count and by sum |
| StalledWorkerIsFenced | A worker frozen past its lease cannot commit an effect, complete, retry or bury a job that was redelivered |
| HandlerThatOutlivesDrainIsFenced | The same, for a handler that ignores cancellation at shutdown |
| PlainHandlerIsAtLeastOnce | The limit: without `CompleteTx`, a crash after the effect repeats the effect |
| PoisonJobEndsDead | A job that kills its worker every time is dead after `max_attempts` |
| SurvivesConnectionTermination | Workers and producers recover from dropped database connections, exactly-once effects hold |
| ShutdownLeavesNothingStranded | SIGTERM in the middle of jobs: each is finished or released, none dead or left running |
| LongJobOnHealthyWorkerRunsOnce | Heartbeats keep a job that outlasts its lease |
| IdempotentEnqueueUnderContention | One job per key from racing calls and overlapping batches, with no deadlock |
| EnqueueTxFollowsTheTransaction | Rollback leaves nothing, commit leaves one job, also when another caller races on the key |
| Payloads | Unicode, nested and 500 KB payloads survive, bad input is `ErrInvalid` and stores nothing |
| EachScheduleTickFiresOnce | Six workers, one schedule: one run per tick, missed ticks collapse into one |
| PriorityOrderWithOneWorker | Priority, then `run_at`, then id. Jobs without a handler are not claimed |
| NothingRunsEarly | Delayed jobs and retry backoff, by the database clock |
| HandlerFailures | Panic, rolled back `CompleteTx` and `Permanent` |
| OperatorActionsDoNotLoseOrRepeatJobs | Cancel racing with claims, concurrent retry, prune keeps dead jobs |
| ThroughputAndLatency | Measures jobs/s and p50/p99 latency, with low floors. Use the benchmark for published numbers |
| ClaimSpeedWithLargeHistory | 200k finished and 40k waiting jobs do not slow claims |
