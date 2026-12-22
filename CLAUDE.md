# job-queue

Read DESIGN.md first; `queue/api.go` is the public contract.

- Tests need Postgres: `TEST_DATABASE_URL=postgres://... go test -race ./...`. Each test makes its own schema.
- Every worker write must be fenced by `id`, `state='running'` and `attempt`.
- Use the database clock for leases, never the worker's.
- README numbers must come from a committed file under `results/`.

## Lessons
