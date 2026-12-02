# QueueFlow incremental roadmap

This roadmap implements [PROJECT_SPEC.md](PROJECT_SPEC.md) in small, independently verifiable steps. Follow [AGENTS.md](../AGENTS.md) for conventions. Each milestone builds on its listed dependencies, but its behavior can be checked without implementing later milestones. Complete only the scope requested for a session.

Status: **M00–M02 complete; M03–M16 not started.** The repository contains the Go policy package, PostgreSQL Compose environment, schema, migration command, unit/integration tests, and CI workflows. Job submission, HTTP, Redis, and worker execution are not implemented yet. A milestone is complete only after its exit checks pass; record the evidence when updating this file.

The main change from the supplied five-stage plan is sequencing: the outbox starts with durable submission, claims precede execution, and CI starts with the first package. Recovering lost Redis state is a required reliability gate, not an optional claim attached to the first happy path.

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

## M03 — Atomic submission and idempotency

**Depends on:** M02.

Implement a store operation that persists the job and generation-1 outbox together. Add normalized request fingerprinting and conflict-safe idempotency resolution. No HTTP or Redis is necessary for this milestone.

**Exit check:** forced transaction failure leaves neither row; concurrent identical keys create exactly one job/outbox; differing content returns a conflict; omitted/default options and reordered JSON object keys compare as specified. Requests without a key create distinct jobs.

**Learn:** transaction boundaries, database-enforced uniqueness, and retrying an ambiguous request safely.

## M04 — Submission and query API

**Depends on:** M03.

Add `cmd/api`, `net/http` handlers for submission, job lookup, and attempt lookup, strict JSON/body limits, consistent errors, liveness, and PostgreSQL-based readiness. Register/validate the initial `numbers.aggregate` payload shape in a shared type catalog.

**Exit check:** HTTP integration tests verify `202` only after committed job/outbox creation, `200` replay, `409` conflict, validation/size failures, and `404` lookup. The API works without Redis. A failed/lost response can be retried with the same key without creating another job.

**Learn:** HTTP semantics, handlers, middleware, `httptest`, and durable asynchronous acceptance.

## M05 — Redis Streams transport adapter

**Depends on:** M01, M02.

Add pinned Redis with persistence, its CI service, and a small adapter for group initialization at `0-0`, versioned-envelope publication, bounded group reads, and acknowledgment. Keep execution policy out of the adapter. Reclaim support can arrive in M10.

**Exit check:** publish before and after group creation, read both entries, observe pending bookkeeping, acknowledge, and verify the entry still exists in the stream. Repeated initialization tolerates an existing group. Malformed envelopes produce typed/inspectable errors.

**Learn:** stream IDs, consumers, groups, pending entries, and the difference between acknowledging and deleting.

## M06 — Transactional outbox dispatcher

**Depends on:** M03, M05.

Add `cmd/dispatcher` and one-row publication transactions with `SKIP LOCKED`, bounded Redis calls, and retry backoff outside transactions. Honor future `available_at` values and record publication only after `XADD` succeeds. Add deterministic failpoints around the publish/commit boundary.

**Exit check:** future rows are not published early; Redis outage leaves rows pending; recovery publishes them; a crash after `XADD` but before PostgreSQL commit causes a recoverable duplicate. Two dispatchers do not lose rows or hold locks indefinitely during a dependency outage.

**Learn:** the dual-write problem, at-least-once publication, row locking, and timeout tradeoffs.

## M07 — Execution claims and conditional success

**Depends on:** M02, M03.

Implement transactional claim and success operations without a running worker. Claims check current generation, due time, state, and budget; create an attempt and lease atomically. Success checks the valid lease and finalizes the job/attempt together. Expose explicit claim outcomes so callers can distinguish terminal, stale, busy, and early deliveries.

**Exit check:** concurrent claims produce one current lease/attempt; early and stale-generation deliveries cannot claim; expired or wrong tokens cannot finalize; success rollback preserves consistent job/attempt state. Document and test read-back behavior for an unknown claim/outcome commit.

**Learn:** row locks, conditional updates, current database time, and authority versus delivery ownership.

## M08 — One complete successful job

**Depends on:** M04, M05, M06, M07.

Add `cmd/worker`, one execution slot, and the deterministic `numbers.aggregate` handler. Reserve capacity before reading, execute only after a confirmed claim, commit success before acknowledgment, and safely leave unresolved work pending. Add container builds and Compose wiring for API, dispatcher, and worker.

**Exit check:** submit through HTTP and observe the result/attempt. Interrupt acknowledgment after a committed success, then publish the same envelope again in the test; the worker acknowledges that duplicate without invoking the completed handler. Automatic recovery of the original pending entry belongs to M10 and is not required for this milestone.

**Learn:** dependency wiring, the first vertical slice, and ordering durable state before acknowledgment.

**Capability boundary:** working happy path only; automatic failure recovery is incomplete. Temporary execution/finalization failure leaves a recoverable durable record rather than fabricating success.

## M09 — Retry scheduling and dead-letter state

**Depends on:** M07, M08.

Add failure classification, atomic attempt/job failure transitions, persisted equal-jitter backoff, new scheduling generations, and terminal `dead` records. Implement `demo.flaky` using persisted attempt metadata. Bound result serialization, handle cooperative timeouts/panics, and use a fresh bounded finalization context.

**Exit check:** unit tests prove delay bounds; integration tests show a future retry cannot claim early, an old generation cannot claim a later retry, permanent failures stop immediately, and retryable failures stop at the configured total attempts. Restarting services preserves the chosen retry time. Failure commit rollback creates no partial retry/outbox.

**Learn:** retry storms, deterministic testing of randomness, transient versus permanent failures, and cooperative cancellation.

## M10 — Expired attempts and pending-entry recovery

**Depends on:** M09.

Add the shared expired-attempt transaction, a PostgreSQL expired-lease scan in the dispatcher process, and bounded `XAUTOCLAIM` scanning in workers. Keep the reclaim cursor, distinguish Redis idle time from lease validity, and leave busy/early deliveries pending.

**Exit check:** kill a worker after claim/before execution and during execution; a new attempt eventually runs or the job becomes dead. Kill on the final attempt and prove finalization without another claim. Race completion against recovery and prove one durable outcome. A stale worker cannot overwrite a newer attempt; reclaiming a still-valid lease does not execute a duplicate.

**Learn:** leases, failure detection, stale workers, pending-entry recovery, and fencing limitations.

## M11 — Recovery after transport loss

**Depends on:** M06, M10.

Extend reconciliation to overdue queued jobs: retain/re-arm the current generation's outbox row, repair a missing row, and never advance generation for transport repair. Bound scans and publication rate; recreate a missing stream/group safely. Retain recovery rows rather than deleting published intent.

**Exit check:** delete a published entry, including a pending one; separately remove the stream/group. Surviving unfinished jobs recover from PostgreSQL. Terminal handlers do not rerun, attempts stay bounded, future schedules are respected, and a slow backlog does not have its older valid messages invalidated. Concurrent publisher/reconciler tests preserve the unique dispatch row and eventually make progress.

**Learn:** reconciliation, safety versus liveness, recovery sources, and why broker persistence is not the whole reliability story.

**Capability boundary:** the core message-loss recovery design is now present; broad fault-tolerance claims still require M14's combined evidence.

## M12 — Bounded concurrency and process lifecycle

**Depends on:** M10, M11.

Expand the single slot into a configurable bounded pool, use unique consumer identities, add graceful intake stop/drain/finalization, and implement reconnect/backoff behavior. Validate timing settings and configure container termination grace. Exercise horizontal scaling with the same handler catalog across workers.

**Exit check:** several worker processes handle a shared queue without exceeding configured capacity or attempt limits. SIGTERM drains within bounds; SIGKILL recovers. An uncooperative test handler retains its slot until isolated process termination rather than causing unlimited replacements. Dependency outages do not leak goroutines or create busy loops.

**Learn:** goroutine ownership, channels/semaphores, cancellation, backpressure, and graceful shutdown.

## M13 — Operational visibility

**Depends on:** M12; add basic structured logging earlier wherever needed.

Expose Prometheus metrics, per-role readiness, bounded structured diagnostics, queue/outbox age, attempt outcomes, and recovery counters. Document time/latency definitions, metric labels, storage growth, configuration, and local troubleshooting. Keep sensitive data out of logs and metrics.

**Exit check:** a flaky job can be traced through logs and attempt history; metrics reflect retries, success/dead outcomes, and recovery. A Redis outage leaves API readiness true when PostgreSQL is usable, while worker/dispatcher readiness reflects the outage. Metric labels remain bounded as job count increases.

**Learn:** liveness versus readiness, useful observability, and metric cardinality.

## M14 — Reproducible local reliability release

**Depends on:** M13.

Consolidate the specification's failure matrix into an automated integration/process suite with isolated resources, failpoints, and bounded waits. Make a fresh checkout runnable through documented commands. Extend GitHub Actions to build images and run the service-backed suite; document guarantee limits and retained data.

**Exit check:** baseline Go checks, race checks, migration checks, and the failure suite pass. A run of 1,000 accepted IDs with injected outages/crashes accounts for every job as terminal or explicitly recoverable, then demonstrates eventual terminal states after recovery under the bounded test workload. Preserve test commands/configuration/results with the release notes.

**Learn:** fault injection, evidence-backed guarantees, reproducible operations, and the difference between process fault tolerance and infrastructure high availability.

## M15 — Measured scaling

**Depends on:** M14.

Add a repeatable load driver and benchmark report comparing 1, 2, 4, and 8 worker processes with documented per-process and total concurrency. Use both short and slower handlers. Report throughput, p50/p95/p99 latency, failure rate, resource utilization, queue/outbox growth, workload size, environment, and software versions.

**Exit check:** another developer can reproduce the experiment and distinguish measurement from a theoretical capacity estimate. Identify the observed bottleneck and justify any subsequent optimization with before/after measurements. Do not set an arbitrary jobs-per-second target in advance.

**Learn:** load generation, saturation, latency distributions, capacity planning, and optimization based on evidence.

## M16 — Go client and supported custom-handler example

**Depends on:** M14; M15 is independent performance work.

Add a small Go submission/polling client and an example worker with a custom registered handler using the documented metadata/idempotency contract. Keep the API/worker type catalog aligned. Add usage documentation and an example external-effect deduplication boundary.

**Exit check:** a fresh-checkout walkthrough submits, executes, inspects, and retries a supported custom job; duplicate client submission references the same job. Documentation makes clear that handler code is trusted and retries can repeat external effects.

**Learn:** stable public contracts, context-aware clients, extension boundaries, and practical developer experience.

## Later decisions, outside the initial release

Consider admission quotas and tested retention before sustained workloads; authentication/TLS and authorization before exposure outside the trusted environment; then optional heartbeat leases, cancellation, manual replay, multiple queues, SDK versioning, a Redis dead-letter projection, and cloud deployment. Each requires a separate small design with failure tests. PostgreSQL backups/replication, Redis failover, and service-level objectives belong to a deployment plan, not an implied property of Docker Compose.

The next implementation session starts at **M03**: one store operation that atomically creates a job and its initial outbox row, with normalized fingerprints and conflict-safe idempotency.
