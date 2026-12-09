# QueueFlow incremental roadmap

This roadmap implements [PROJECT_SPEC.md](PROJECT_SPEC.md) in small, independently verifiable steps. Follow [AGENTS.md](../AGENTS.md) for conventions. Complete only the scope requested for a session.

Status: **M00–M02 and M07–M12 complete. Only the optional M13 remains.** The repository contains:
- the Go policy package;
- the PostgreSQL Compose environment, schema, and migration command;
- the store's enqueue (with per-queue idempotency), claim, complete, fail, heartbeat, release, and recovery operations, with transition triggers;
- the HTTP API (`cmd/api`) and the shared job catalog;
- the worker (`cmd/worker`), with heartbeats, lease recovery, graceful shutdown, and `LISTEN/NOTIFY` wake-ups;
- Prometheus metrics from the workers and the API, JSON logs, and the `queueflow` command (`cmd/queueflow`);
- the benchmark and chaos harness (`cmd/bench`), its saved results in `docs/bench/`, and the analysis in [benchmarks.md](benchmarks.md);
- unit and integration tests, and CI workflows.

A milestone is complete only after its exit checks pass; record the evidence when updating this file.

**Plan change, 2026-12-08.** QueueFlow became PostgreSQL-only: workers claim directly from PostgreSQL, with no Redis Streams, outbox, or dispatcher. The milestones now follow [QueueFlow_improvements.md](../QueueFlow_improvements.md) and keep its numbers. M03–M06 (outbox submission, HTTP API over Redis, Streams adapter, dispatcher) are retired. The HTTP API returns as M09. Every milestone ends with `go test -race ./...`, passing integration tests against real PostgreSQL, a commit, and an entry in [results.md](results.md) explaining what changed and why.

## M00 — Architecture and project guidance

Deliver the reviewed requirements, lifecycle, reliability limits, contributor conventions, and this roadmap.

**Exit check:** the three documents agree on state, transaction ordering, failure boundaries, and implementation scope; internal links resolve. No application code is added.

**Learn:** distinguish a proposed guarantee from evidence that it holds.

## M01 — Go foundation and policy types

**Depends on:** M00.

Choose and pin the Go toolchain/module path, introduce the smallest `internal/jobs` package for job states and submission limits, and add unit tests for invalid options and defaults. Add a concise README with working build/test commands and a GitHub Actions workflow for formatting, vet, unit tests, race detection, and build. Do not scaffold unused services.

**Exit check:** a fresh checkout can run the baseline Go checks; invalid attempt limits and unknown state values fail predictably. CI is configured to run the same checks. M01 handles typed Go inputs; HTTP/JSON input-shape validation belongs to M04.

**Learn:** modules, packages, types, errors, table-driven testing, and repeatable builds.

**Evidence (2026-11-16):** module `github.com/anthonychanng/queueflow` pins Go 1.27.4. The standard-library-only `internal/jobs` package validates state values and resolves omitted/explicit attempt limits. Seventeen table-driven cases and an executable example pass. `gofmt -l .` reports no files; `go vet ./...`, `go test ./...`, `go test -race ./...`, and `go build ./...` all passed locally on macOS arm64 using a checksum-verified temporary Go toolchain. The CI YAML and documentation links were validated. At M01 completion, hosted GitHub Actions had not run because the local repository had no configured remote; hosted evidence is recorded under M02 below.

## M02 — PostgreSQL environment and schema

**Depends on:** M01.

Add pinned PostgreSQL to Docker Compose, a persistent volume, an example environment file, and an explicit migration command/tool. Create the jobs, attempts, and outbox schema with the constraints and indexes in the spec. Establish integration-test isolation and a PostgreSQL service in CI. Implement connection/configuration wiring only as needed by these tests.

**Exit check:** migrations apply to an empty database and rerun safely through the migration tool; invalid status/count/lease combinations are rejected; transaction rollback leaves no partial rows. Document a local reset procedure for test data.

**Learn:** SQL constraints, indexes, migrations, connection pools, transactions, and container networking.

**Evidence (2026-12-01):** PostgreSQL 18.7 Bookworm is pinned by the same multi-platform image digest in Compose and CI. `pgx/v5` 5.13.0 supplies a bounded connection pool; Goose 3.30.0 applies embedded, numbered SQL migrations with transactional version tracking and an advisory lock. The schema includes the jobs, attempts, and outbox tables, row constraints, foreign keys, uniqueness, and three partial scan indexes. `go.sum` records dependency checksums.

All baseline checks passed locally on macOS arm64 with checksum-verified Go 1.27.4: `gofmt -l .` produced no filenames; `go vet ./...`, `go test ./...`, `go test -race ./...`, and `go build ./...` passed. `go vet -tags=integration ./...`, the real PostgreSQL integration suite, and `go test -race -tags=integration -count=1 -timeout=2m ./tests/integration/...` passed. The twelve top-level integration tests cover migration reruns, competing migration runners, failed DDL rollback, isolated schemas, valid and invalid row combinations, byte limits, numeric JSON preservation, uniqueness/foreign keys, and transaction rollback. Missing configuration and a stopped PostgreSQL service were separately verified to fail clearly. `go mod verify`, Compose validation, CI YAML parsing, and repository documentation file-link checks passed.

The migration CLI applied one migration on an empty database and zero on subsequent runs. A stored marker and migration history survived Compose container removal/recreation with the named volume retained; the CLI again applied zero migrations. No test schemas remained afterward. The disposable verification project and its volume were removed. Setup, inspection, and destructive local reset commands are documented in [README.md](../README.md); [M02_WALKTHROUGH.md](M02_WALKTHROUGH.md) explains the implementation. On 2026-12-01, both hosted GitHub Actions jobs passed for the initial published commit `377f1f9`: [Go baseline and PostgreSQL integration results](https://github.com/AnthonyChanng/queueflow/actions/runs/46801979565). These checks establish schema and transaction behavior; the atomic submission operation remains M03.

## M03–M06 — Retired

These covered the Redis-based design: atomic job-plus-outbox submission, an HTTP API, the Redis Streams adapter, and the outbox dispatcher. The PostgreSQL-only plan has no outbox or transport. Submission is now M08, and the HTTP API is M09.

## M07 — Claim, complete, fail

**Depends on:** M02.

Add a migration with `queue`, `priority`, and the `cancelled` state; replace the due-job index with a claim index on `(queue, priority DESC, next_run_at, id) WHERE status = 'queued'`; drop the unused outbox table; and add a trigger that enforces job and attempt state transitions. Implement store operations: a batched claim with `FOR UPDATE SKIP LOCKED` that creates attempt rows and fresh lease tokens in the same statement; `Complete` and `Fail`, conditional on the current, unexpired lease token; and full-jitter backoff in `internal/jobs`. No worker process yet.

**Exit check:** 8 concurrent claimers over 10,000 jobs claim each exactly once, with one attempt row per claim. Delayed jobs are not claimed early, and priority and queue are honored. Wrong or expired lease tokens get `ErrLeaseLost` and change nothing. Retryable failures stop at `max_attempts`, and a permanent failure kills the job at once. A forced finalization failure rolls back both rows. Illegal transitions fail even as raw SQL. Backoff bounds are unit-tested.

**Learn:** `SKIP LOCKED`, data-modifying CTEs, conditional updates, leases versus worker identity, and database-enforced state machines.

**Evidence (2026-12-08, commit `4cb14af`):** every exit check passed against PostgreSQL 18.7 in Compose, on macOS arm64 with Go 1.27.4.
- `gofmt -l .` printed nothing. `go vet` (with and without the integration tag), `go test ./...`, `go test -race ./...`, and `go build ./...` passed.
- The integration suite passed with and without `-race`: 24 top-level tests, 12 of them new.
- 8 concurrent claimers over 10,000 jobs claimed each job exactly once, with one matching attempt row per claim.
- Hand-injected bugs showed the tests are sensitive. Removing `FOR UPDATE SKIP LOCKED` produced duplicate claims. Removing the expiry check let an expired lease complete. Both made the tests fail.
- A scratch-schema check upgraded a populated M02 database to migration 00002 and kept every row valid.

[results.md](results.md#m07-claim-complete-fail-2026-12-08) has the details, design choices, and interview questions.

## M08 — Enqueue with idempotency

**Depends on:** M07.

`Enqueue(ctx, queue, kind, payload, options)` and `EnqueueTx(ctx, tx, ...)` with priority, run-at, `max_attempts`, and an optional idempotency key. Resolve duplicates with the unique constraint (`INSERT ... ON CONFLICT DO NOTHING RETURNING`, then read the existing row), never check-then-insert. First decide the open question in the spec: keep the fingerprint conflict check (recommended), and scope keys per queue or deployment-wide.

**Exit check:** concurrent identical keys create one job and every caller gets its ID; the chosen conflict rule is tested; a rolled-back caller transaction leaves no job; requests without a key create distinct jobs.

**Learn:** uniqueness under races, transactional enqueue, and why a fingerprint matters.

**Evidence (2026-12-08, commit `3067ce7`):** every check passed, with the integration suite run both with and without `-race`.
- The decision was made: keep the fingerprint conflict check, and scope keys per queue (migration 00003).
- 16 concurrent identical submissions created one job, and every caller got its ID.
- Every kind of content change conflicts. Equal content in another JSON spelling replays.
- An `EnqueueTx` rollback removes the job and the caller's own row. A conflict inside `EnqueueTx` leaves the transaction usable.
- Hand-injected bugs showed the tests are sensitive. Removing `ON CONFLICT DO NOTHING`, or skipping the fingerprint comparison, made the tests fail.

[results.md](results.md#m08-enqueue-with-idempotency-2026-12-08) has the details.

## M09 — HTTP submission and query API

**Depends on:** M08.

Add `cmd/api` with `net/http` handlers for submission, job lookup, and attempt lookup; strict JSON and body limits; consistent errors; and liveness and PostgreSQL-based readiness, as in the spec's HTTP contract.

**Exit check:** HTTP integration tests verify `202` only after the job commits, `200` replay, `409` conflict, validation and size failures, and `404` lookup. A lost response can be retried with the same key without creating another job.

**Learn:** HTTP semantics, `httptest`, and durable asynchronous acceptance.

**Evidence (2026-12-08, commit `9558a6d`):** every check passed, with the integration suite run both with and without `-race`.
- HTTP integration tests verify:
  - `202` only after the commit (an insert failpoint gives `500` and no job);
  - `200` with the same ID on a retry after a lost response;
  - `409` on conflict;
  - the `400`/`413`/`415`/`422` validation paths, with no write on rejection;
  - `404` lookups, and readiness that tracks PostgreSQL and the schema version.
- A smoke test of the real binary in a scratch schema covered submission, replay, reads, readiness, and a SIGTERM shutdown with exit status 0.

[results.md](results.md#m09-http-submission-and-query-api-2026-12-08) has the details.

## M10 — Workers, leases, heartbeats, and crash recovery

**Depends on:** M07, M08.

A `worker` package configured by `Config{Queue, Concurrency, BatchSize, Lease, PollInterval, ReapInterval, DrainTimeout, Notify}`, running the handlers of the shared catalog. It claims in batches, runs handlers in goroutines bounded by `Concurrency`, and cancels a handler's context on lease loss or shutdown. Heartbeats extend the lease every lease/3, conditional on the token. Lease recovery closes expired attempts as `lease_expired` and retries or kills the job. Graceful shutdown drains and returns unfinished jobs to `queued`. Recovered panics count as retryable failures. Use `LISTEN/NOTIFY` on enqueue to wake idle workers, with polling as the fallback, switchable so M12 can compare the two. Add `cmd/worker`.

**Design change, 2026-12-08.** The plan had one reaper at a time under `pg_try_advisory_lock`. Instead, every worker runs recovery, and `FOR UPDATE SKIP LOCKED` keeps concurrent recoverers from waiting for or repeating each other. [results.md](results.md#m10-workers-leases-heartbeats-and-crash-recovery-2026-12-08) explains why.

**Exit check:** a job whose lease is not renewed is recovered. A heartbeat keeps a long job alive past its initial lease. Shutdown drains in-flight jobs and returns unclaimed ones. A panicking handler leads to a retry. A stale worker cannot overwrite a newer attempt. A lease that expires on the final attempt ends in `dead`. Killing a worker process after a claim recovers the job.

**Learn:** leases, heartbeats, failure detection, goroutine ownership, and graceful shutdown.

**Evidence (2026-12-08, commit `5827431`):** every check passed, with the integration suite run both with and without `-race`. Each exit check has an integration test against real PostgreSQL:
- recovery of an unrenewed lease, and `dead` when the last attempt's lease expires;
- a 2 s job kept alive by heartbeats under a 400 ms lease;
- drain on shutdown with no new claims, and release after the drain timeout;
- a panicking handler retried to success;
- a stale worker refused with `ErrLeaseLost` after recovery;
- a `cmd/worker` process killed with SIGKILL mid-job, whose job another worker finished 1.051 s after the kill with a 1 s lease.

Eight bugs were injected one at a time, and each made its test fail. [results.md](results.md#m10-workers-leases-heartbeats-and-crash-recovery-2026-12-08) has the details.

## M11 — Observability and CLI

**Depends on:** M10.

A `/metrics` endpoint: queue depth by state, jobs processed by outcome, enqueue-to-start and handler-duration histograms, and claim batch size. Decide between `client_golang` and a hand-written exposition format first. A `cmd/queueflow` CLI: `enqueue`, `stats`, `inspect <id>`, `retry <id>`, `cancel <id>`, `migrate`. Structured `log/slog` logs with job ID, attempt, and worker ID.

**Exit check:** a flaky job can be traced through logs and attempt history, metrics reflect retries and outcomes, and metric labels stay bounded as job count grows.

**Learn:** useful observability and metric cardinality.

**Decisions, 2026-12-08.**
- The metrics format is written by hand in `internal/metrics`, with no `client_golang`. Prometheus's own parser checks it in tests.
- `retry` adds a new job that copies a dead or cancelled one, linked by a new `retry_of` column (migration 00004). A finished job never changes.
- The CLI connects to PostgreSQL directly and uses the store, not the HTTP API.

[results.md](results.md#m11-observability-and-cli-2026-12-08) explains each.

**Evidence (2026-12-08):** every check passed, with the integration suite run both with and without `-race`. Each exit check has an integration test against real PostgreSQL:
- `TestAJobCanBeFollowedThroughLogsAttemptsAndMetrics` submits a `demo.flaky` job through the API. Its ID finds 4 log lines: the API's, then one per attempt. Their attempt numbers and worker ID match the 3 stored attempts, and the counters read 2 retried and 1 succeeded.
- The same test compares the set of series before and after 5 attempts, one of them for a kind the worker does not know. Both sets have 113 series.
- `TestWorkerProcessServesMetrics` scrapes the real `cmd/worker` binary, and `TestAPIMetricsReportQueueDepthFromPostgreSQL` reads queue depth from the API.
- 7 tests run the `queueflow` commands against a real schema, one of them through the built binary.

Fourteen bugs were injected one at a time, and each made its test fail.

## M12 — Benchmark and chaos harness

**Depends on:** M10, M11.

`cmd/bench` with `--jobs`, `--workers`, `--batch`, `--handler-ms`, `--notify`, and `--prefill`. Report throughput, enqueue-to-start p50/p95/p99, and claim-query p50/p99. After every run, check that every job ran exactly once unless a recorded crash explains it. Matrix: workers 1, 4, 16, 32 × batch 1, 10 × notify off/on, 3 runs each, reporting median and range. Run PostgreSQL in its own container with documented CPU limits.

Chaos: enqueue 50,000 jobs whose handler sleeps 50–200 ms, run 4 worker processes, and `kill -9` a random worker every 5–10 seconds, restarting it. Assert that every job reaches `succeeded`, report how many ran more than once and that kills explain them all, and measure recovery time from kill to re-run. Repeat 10 times. Record results and the bottleneck analysis in `docs/benchmarks.md`.

**Exit check:** another developer can reproduce each result from the recorded command, SHA, hardware, and PostgreSQL setup.

**Learn:** load generation, latency distributions, fault injection, and evidence-backed claims.

**Decisions, 2026-12-09.**
- The benchmark runs real workers (`internal/worker`) in its own process, and the chaos run starts real worker processes and kills them with `SIGKILL`. Nothing is simulated except the handler's work.
- Every run ends with a correctness check, and a run that fails it is not a result. The handler counts its own runs, so the check does not rest on the rows the queue wrote about itself.
- Throughput and start latency come from timestamps PostgreSQL wrote, so no figure compares two clocks. A run during which a clock was stepped is thrown away and repeated.
- Each result is one line of JSON that records the commit, the Go version, the PostgreSQL version and settings, and the container's CPU and memory limits, read from the running system.
- PostgreSQL's CPU use is read from the container's own accounting, and what sessions wait for is sampled from `pg_stat_activity`, so the bottleneck analysis rests on measurements.
- The flags are spelled the Go way, with one dash (`-jobs`, `-workers`, `-batch`, `-handler-ms`, `-notify`, `-prefill`). `flag` accepts two dashes as well.
- Four experiments were added to the planned matrix, each to answer a question the matrix raised: commits that do not wait for the disk, a 20 ms handler, the same handlers in fewer workers, and notify off and on by turns.

[results.md](results.md#m12-benchmark-and-chaos-harness-2026-12-09) explains each.

**Evidence (2026-12-09):** 139 runs, 2,718,480 jobs, at commit `9842d1b`. Every run passed its check and none saw a clock step. [benchmarks.md](benchmarks.md) has every table.
- **Reproducible.** [`scripts/bench.sh`](../scripts/bench.sh) holds the command behind every table, and [benchmarks.md](benchmarks.md#what-it-was-measured-on) records the commit, the hardware, Docker's limits, and the PostgreSQL settings. The `postgres-bench` service in `compose.yaml` fixes the container at 4 CPUs and 2 GiB.
- **Matrix.** Workers 1, 4, 16, 32 × batch 1, 10 × notify off, on, three runs each: 48 runs. The best setup, 4 workers with batch 10, drained 3,170 jobs/s (2,988 to 3,215). 32 workers were slower than one.
- **Latency.** At 100 jobs/s, start latency was 0.84 ms at p50 and 33 ms at p99 with `LISTEN/NOTIFY`, and 509 ms and 994 ms with polling once a second.
- **Chaos.** 10 runs of 50,000 jobs with 132 kills: every job succeeded, 2,038 ran more than once, and a recorded kill explains each. Jobs were back in the queue 2.00 to 2.06 s after the kill at the median, with a 2 s lease.
- **Bottlenecks.** PostgreSQL's 4 CPUs fill from 16 workers on; a job costs six statements, and with 1 and 4 workers sessions spend 49 to 61% of their busy time waiting for the client to send the next one; completions wait for row locks held by other workers' claims; the disk limits enqueuing and not draining. Each has its measurement in [benchmarks.md](benchmarks.md#where-the-time-goes).
- **The check catches bugs.** Five bugs were planted one at a time and each made a run fail.

## M13 — Stretch

A design note comparing QueueFlow with River, Oban, and Sidekiq. A tested retention job that deletes old succeeded rows in batches. An `EXPLAIN ANALYZE` of the claim query at 1 million queued rows, saved to `docs/perf/`, showing that it uses the partial index.
