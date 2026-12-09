# QueueFlow contributor instructions

## Project intent and current scope

QueueFlow is a Go learning project built to production-style engineering standards: a durable, at-least-once job queue on PostgreSQL with explicit state transitions, understandable modules, bounded resource use, and demonstrated recovery behavior. The owner wants to learn the reasoning behind the system, not receive an entire application in one change.

The repository currently contains the planning documents, M01's Go policy package, M02's PostgreSQL environment, migration command, and CI service, M07's claim, complete, and fail store operations with transition triggers, M08's idempotent enqueue, M09's HTTP API, M10's worker with heartbeats, lease recovery, and graceful shutdown, M11's metrics, JSON logs, and `queueflow` command, and M12's benchmark and chaos harness with its recorded results. Since 2026-12-08 the design is PostgreSQL-only (no Redis, outbox, or dispatcher), and milestones follow [QueueFlow_improvements.md](QueueFlow_improvements.md). Only the optional M13 (stretch) remains; do not start it unless asked. [docs/results.md](docs/results.md) explains each milestone's design choices, and [docs/benchmarks.md](docs/benchmarks.md) records what was measured. Read [docs/PROJECT_SPEC.md](docs/PROJECT_SPEC.md) and [docs/ROADMAP.md](docs/ROADMAP.md) before changing behavior. Planned features are not implemented guarantees. Update status only when the milestone's exit checks have actually passed.

Implement the milestone or slice the user requests. Complete that authorized scope, including necessary tests and documentation, without asking permission for routine implementation choices. Do not treat the roadmap as authorization to build every remaining milestone. Avoid empty package trees, speculative abstractions, unrelated refactors, and dependencies for future features.

## Incremental workflow

1. Inspect existing code, instructions, working-tree changes, and the relevant milestone. Preserve unrelated user work.
2. State the small outcome and the important tradeoff in plain language. If the spec needs to change, explain the failure scenario motivating the change and update it alongside the code.
3. Build one reviewable behavior through the necessary layers. Prefer direct code with explicit transaction boundaries over a generic framework.
4. Test the behavior and its relevant failure boundary. Add real-service coverage when correctness depends on PostgreSQL semantics.
5. Run the checks supported by the repository at that point. Report exactly what passed, what was not run, and any remaining limitation.
6. Update affected READMEs alongside the milestone status/evidence and explain how to exercise the change. Suggest the next small step without implementing it automatically.

## Documentation as the project grows

- Improve the root README and any affected existing component READMEs as part of each implementation milestone or behavior change. Documentation upkeep is part of finishing the change.
- Keep the README useful to someone arriving from GitHub: explain what works today, prerequisites, setup, configuration, runnable examples, testing, and current limitations. Update commands and defaults when the implementation changes; do not present planned features as available.
- Explain the purpose of each new capability and its main engineering tradeoff in plain language. Link to code and focused walkthroughs that help the owner study the implementation and discuss it in interviews.
- Keep the root README concise. Put detailed explanations in `docs/` and milestone history/evidence in the roadmap; add a component README only when it has useful component-specific instructions.
- Keep README status, the specification, and roadmap evidence consistent. Validate changed documentation links and relevant command examples. Documentation-only edits do not require rerunning an unrelated service stack.

## Go and module conventions

- Prefer `net/http`, `context`, `encoding/json`, `log/slog`, and other standard-library facilities. Use `pgx/v5` at the database boundary. Add dependencies only for a current need and explain the choice.
- Keep `cmd/*` entrypoints thin: configuration, dependency wiring, startup, and shutdown. Keep HTTP, domain policy, SQL, and handler execution separate as described in the spec.
- Define small interfaces at consuming boundaries when they enable a meaningful substitution or test. Do not invent a generic repository layer, dependency-injection framework, or one interface per concrete type.
- Use `gofmt`; choose clear names and small functions. Comments explain invariants, transaction ordering, and non-obvious decisions, rather than restating code.
- Accept `context.Context` as the first argument for blocking work, propagate it, and call derived cancellation functions. Bound database, network, and shutdown operations. Finalization may need a separate bounded context after handler cancellation.
- Return errors with useful context and `%w` when wrapping; classify them with `errors.Is`/`errors.As`. Do not log the same error at every layer. Never silently discard unexpected commit, rollback, or acknowledgment failures.
- Avoid mutable global state and unbounded goroutines/channels. Every goroutine needs an owner, cancellation path, and shutdown behavior. Context cancellation cannot forcibly stop a handler.
- Use explicit request/response and domain types. Keep payload/result JSON at the handler boundary. Pass job ID and attempt metadata explicitly.
- Inject retry randomness and clocks only where behavior depends on them. PostgreSQL time remains authoritative for database schedules and lease checks.
- Use environment-based, validated configuration. Pin toolchains, libraries, container images, and CI dependencies when introduced; commit `go.sum`. Do not add secrets or real payload data to fixtures/logs.

## Reliability rules that changes must preserve

- PostgreSQL is the only authoritative store. Do not add a second system whose state can disagree with it.
- Claim only `queued`, due jobs below their attempt limit, with `FOR UPDATE SKIP LOCKED`. Increment attempts, assign a fresh lease token and expiry, and insert the attempt row atomically. Execute only after a confirmed claim commit. A claim never takes a `running` row, even one whose lease has expired.
- Finalize the job and its current attempt together, conditional on `running`, the current lease token, and an unexpired lease measured by PostgreSQL time after the row lock is held. Check affected rows. A lease token, not a worker ID, authorizes finalization. Treat an ambiguous commit as unknown until resolved from durable state.
- Close an expired attempt as `lease_expired` before scheduling a replacement; exhausted jobs must become `dead`. Completion and recovery compete for the same row lock.
- Let the transition trigger enforce allowed states; never bypass it. Terminal jobs never become runnable again in this release: retrying one inserts a new job that copies it.
- Give every metric label a fixed set of values. Job IDs, worker IDs, and error text go to logs, never to labels.
- Persist retry schedules in `next_run_at`; no sleeping goroutine owns a retry. Never run handlers or sleep inside a transaction. Lock order: job, then attempt.
- Heartbeats extend a lease only for the current token. On lease loss, cancel the handler's context and do not finalize.
- Keep external effects idempotent where needed. Do not claim exactly-once execution, hard in-process timeout enforcement, or infrastructure high availability.

## Persistence and API conventions

Use numbered SQL migrations once schema work starts. Never rewrite an applied migration; add a corrective migration. Parameterize queries and use constraints for uniqueness and row-local invariants. Keep multi-row operations within explicit store transactions and test rollback. Do not use SQLite or mocks as evidence of PostgreSQL concurrency correctness.

Enforce documented API limits, validation, error codes, and fingerprint semantics. Use the unique idempotency constraint to resolve races, not check-then-insert logic. Keep scheduling generation (times scheduled) and execution attempts distinct. Do not alter retention, cleanup, public exposure, or idempotency expiry without updating the spec and relevant tests.

## Testing and CI expectations

Before a Go module exists, validate documentation and links; do not claim Go build/test results. Once applicable, the baseline is:

```sh
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
go build ./...
```

`gofmt -l` must produce no filenames; format changed Go files before reporting success. Run targeted tests while developing, then the applicable baseline before completing code changes. If the environment cannot run a required check, state that limitation instead of implying a pass.

- Unit tests use table-driven cases for meaningful policy: validation, fingerprint normalization, retry bounds, error classification, and state eligibility. Use `httptest` for HTTP behavior. Avoid tests that merely mirror implementation details.
- Integration tests use real pinned PostgreSQL, isolated schemas or databases, deterministic barriers/failpoints, cleanup, and bounded polling. Add an `integration` build tag and document required environment variables when the suite is introduced: `go test -tags=integration ./tests/integration/...`.
- Tests requiring services must fail clearly when those services are missing in the integration CI job; do not silently skip the intended coverage.
- Add concurrency tests for competing claims/submissions and recovery races. Add process-level tests for kills between claim, execution, and finalization. Mocks alone cannot prove distributed reliability.
- Test transient and permanent errors, exhausted attempts, expired leases, stale workers, and ambiguous outcomes as their milestones arrive. Assert durable state and handler invocation counts, not just HTTP success.
- Start GitHub Actions with the first Go package and add service-backed checks as adapters arrive. Keep checks proportional to the change; documentation-only edits do not require starting an unrelated stack.
- Benchmarks must describe workload, environment, total concurrency, latency distribution, throughput, and failures. Never invent performance numbers.
- A performance number goes into a document only from a result file in `docs/bench/`, which records the commit and the setup. Tables in [docs/benchmarks.md](docs/benchmarks.md) are printed by `bench report`. After a change that could move the numbers, measure again with `scripts/bench.sh` and replace both; do not edit a number by hand.
- Build the benchmark binary from a clean tree, so each result records an unmodified commit. Run it only against the `postgres-bench` container: it reads `QUEUEFLOW_BENCH_DATABASE_URL` and never `DATABASE_URL`.
- A benchmark or chaos run that fails its correctness check is a bug to investigate, not a result to rerun. Do not edit `scripts/bench.sh` while it is running.

When explaining a change, lead with the resulting behavior, explain the key technical decision, and show the relevant evidence. Keep the code and explanation small enough for the owner to study.
