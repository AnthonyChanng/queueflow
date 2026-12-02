# QueueFlow project specification

Status: the Go policy package and M02's PostgreSQL environment, schema, migration command, and integration tests are implemented. The job submission operation, API, Redis adapter, and worker system are not implemented yet. This document describes the intended system, not guarantees already demonstrated. See [ROADMAP.md](ROADMAP.md) for delivery and verification gates and [AGENTS.md](../AGENTS.md) for development conventions.

## 1. Purpose and scope

QueueFlow is a self-hosted background job processing system written in Go. Applications submit supported jobs over HTTP, receive a durable job ID, and poll for status, results, and attempt history. Distributed workers execute registered Go handlers using Redis Streams for delivery and PostgreSQL for durable state.

The project is also a learning exercise in Go, transactions, concurrency, failure recovery, and operations. Prefer small modules and explicit control flow. Every reliability claim must eventually have a reproducible failure test.

### Requirements

| ID | Requirement |
| --- | --- |
| F1 | Validate and durably accept jobs, including during a Redis outage. |
| F2 | Return job status, bounded results, errors, and ordered attempt history. |
| F3 | Support optional submission idempotency with conflicting requests rejected. |
| F4 | Execute registered handlers with bounded worker concurrency and cooperative deadlines. |
| F5 | Retry transient failures with persisted backoff and jitter; stop at a finite attempt limit. |
| F6 | Recover abandoned attempts and unfinished work whose Redis messages were lost. |
| F7 | Preserve terminal failures and attempt history in PostgreSQL for inspection. |
| F8 | Run locally with Docker Compose and verify behavior in GitHub Actions. |
| F9 | Expose structured logs, health/readiness, metrics, and reproducible benchmarks. |

The first complete local release uses one logical queue, one consumer group, one trusted deployment, and workers with the same handler registry. Start with `numbers.aggregate` as a deterministic handler and add `demo.flaky` for controlled failures. The flaky handler uses the persisted attempt number, not a process-local counter. A real report integration comes later.

Initial exclusions: arbitrary uploaded code, multi-tenancy, public unauthenticated hosting, strict FIFO execution, priorities, cron scheduling, workflows/DAGs, cancellation, manual requeue, long-running jobs requiring heartbeats, a dashboard, Kubernetes, and AWS deployment. A Go client and custom-worker example follow the reliable local release. Docker Compose is a local environment, not a high-availability deployment.

## 2. Architecture review and decisions

The proposed division of responsibilities is sound. The transactional outbox, database claims, and acknowledgment ordering are the right foundation. The following changes close gaps in the supplied plan.

| Issue or detail to settle | Decision and reason |
| --- | --- |
| The roadmap adds the outbox after the first functioning queue. | Introduce it with the first persistent submission. Job creation and dispatch intent must commit together from the start; otherwise an API/Redis dual write can strand an accepted job. |
| The simplified claim query also steals expired running jobs. | Separate execution claims from expired-attempt recovery. Recovery closes the previous attempt and either schedules a retry or marks the job `dead`, including when the final attempt expires. |
| Messages contain only a job ID. | Include a scheduling generation. An old delivery must not claim a newer retry, even after that retry becomes due. |
| The distinction between lease ownership and physical execution needs an explicit contract. | A lease conditionally authorizes database transitions. It cannot stop a paused handler from continuing or undo an external side effect. Preserve the plan's requirement for handler-level idempotency where effects matter. |
| A 30-second handler limit is treated as enforceable in-process. | Go cancellation is cooperative. Require handlers to observe context, retain capacity until they exit, and document process isolation as a later option for hard termination. |
| A failed claim could be treated as safe to acknowledge. | Classify why claiming failed. A live lease, future schedule, or unknown database outcome must remain recoverable. |
| Reconciliation appears late in the roadmap without a concrete repair protocol. | The outbox covers publication failures, but a recorded publication can later disappear from Redis. Define reconciliation from PostgreSQL and require it before claiming recovery from message loss. |
| Idempotency equality and race behavior are underspecified. | Enforce uniqueness in PostgreSQL and compare a normalized request fingerprint, including concurrent submissions. |
| Operational bounds are unspecified. | Bound payloads, results, reads, handler concurrency, network calls, and recovery batches. Define retention and readiness explicitly. |

The outbox solves a database/message dual write but can publish duplicates; consumers must tolerate them. This is the behavior described in the [transactional outbox pattern](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html).

PostgreSQL alone could implement this queue with fewer moving parts. Keeping Redis Streams is an intentional learning and delivery-layer choice, not a throughput claim. PostgreSQL remains on the execution path for every attempt and may be the bottleneck. Measure before optimizing.

## 3. Components and boundaries

```mermaid
flowchart LR
    C[Client] -->|Submit / poll| A[Go HTTP API]
    A -->|Job + outbox transaction / reads| P[(PostgreSQL)]
    P -->|Due outbox rows| D[Dispatcher]
    D -->|XADD| R[(Redis Streams)]
    R -->|Delivery / reclaim| W[Go workers]
    W -->|Claim / attempt / outcome| P
    W -->|XACK after durable resolution| R
    E[Reconciler] -->|Expire leases / repair dispatch intent| P
```

| Component | Owns |
| --- | --- |
| API | HTTP validation, submission idempotency, durable acceptance, status queries. No direct Redis publishing. |
| PostgreSQL | Authoritative job state, immutable request data, attempts, leases, retry schedules, outbox, dead-letter records. |
| Dispatcher | Publishing due outbox rows and recording successful publication. It does not run handlers. |
| Redis Streams | Transport entries, consumer-group delivery, pending-entry tracking, acknowledgments. It is not authoritative job storage. |
| Worker | Bounded delivery consumption, transactional execution claims, handler invocation, conditional outcome commits, acknowledgments. |
| Reconciler | PostgreSQL-driven expired-attempt recovery and repair of dispatch intent for overdue queued jobs. |

Use three initial binaries: `cmd/api`, `cmd/worker`, and `cmd/dispatcher`. The dispatcher hosts separately testable publishing and reconciliation loops. Workers may invoke the same expired-attempt recovery operation when a reclaimed delivery reveals an expired lease. Both paths use the same database transaction; neither owns a separate state machine.

Use the standard library (`net/http`, `context`, `encoding/json`, `log/slog`) first, `pgx/v5` for PostgreSQL, `go-redis/v9` for Redis, and the Prometheus Go client when metrics are introduced. Choose and pin supported toolchain, library, and container versions in their implementation milestones. The Streams adapter requires `XAUTOCLAIM`; test its response handling against the pinned Redis version rather than depending on newer optional commands.

Planned structure; create directories only when they acquire real code:

```text
cmd/{api,worker,dispatcher}  configuration, wiring, process lifecycle
internal/api                HTTP transport and middleware
internal/jobs               domain types, validation, retry policy
internal/store              PostgreSQL queries and transaction boundaries
internal/queue              Redis Streams adapter
internal/worker             execution, capacity, recovery coordination
internal/dispatcher         outbox publishing
internal/reconciler         expired-attempt and delivery repair loops
internal/handlers           registered demonstration handlers
migrations                  ordered SQL schema changes
tests/integration           real PostgreSQL/Redis and process-failure tests
benchmarks                  load drivers and measured reports
.github/workflows           incremental CI checks
docs                        specifications and operating notes
```

## 4. API and handler contract

### HTTP behavior

| Endpoint | Contract |
| --- | --- |
| `POST /v1/jobs` | Return `202 Accepted` with job ID, current status, and `Location` only after the job and initial outbox row commit. A matching idempotent replay returns `200 OK` and the existing ID/current state. |
| `GET /v1/jobs/{id}` | Return state, attempt count/limit, timestamps, next eligible time, result when successful, and a sanitized last error when present. Unknown ID: `404`. |
| `GET /v1/jobs/{id}/attempts` | Return attempts ordered by attempt number. At most ten attempts in this release, so pagination is unnecessary. Unknown job: `404`. |
| `GET /healthz` | Process liveness; a dependency outage alone does not make the process dead. |
| `GET /readyz` | Role-specific readiness using bounded dependency checks. API needs PostgreSQL and schema compatibility; worker/dispatcher need PostgreSQL and Redis. Return `503` when not ready. |
| `GET /metrics` | Prometheus metrics on an internal listener once observability is implemented. |

Example submission:

```http
POST /v1/jobs
Content-Type: application/json
Idempotency-Key: aggregate-4821

{"type":"numbers.aggregate","payload":{"numbers":[1,2,3]},"max_attempts":3}
```

```json
{"job_id":"8f79b30e-3ad2-4e6b-9c7d-08c29a8bdf42","status":"queued"}
```

Omitted `max_attempts` defaults to 3; an explicit value must be an integer from 1–10, including the first attempt. Explicit zero is invalid, and JSON `null` is not omission. A queued job is durably accepted; it need not yet have a Redis entry. Retry waiting is represented by `queued` with a future `next_run_at`.

Initial limits: 64 KiB request body, 64 KiB serialized result, and 4 KiB stored error summary. Large inputs/results belong in external storage referenced by an ID. Require JSON, reject unknown envelope fields, duplicate JSON keys, trailing content, and invalid field types. Use `400` for malformed input, `413` for oversized input, `415` for unsupported content type, `422` for unsupported job types or invalid job options/payloads, and `409` for an idempotency conflict. Return a consistent JSON error shape with a stable code and safe message. Use UTC RFC 3339 timestamps.

Redis unavailability does not block acceptance while PostgreSQL can commit and admission limits permit. Database unavailability prevents confirmed acceptance. A lost response or ambiguous commit may still mean the job exists: clients retry with the same idempotency key, not a fresh key. No promise of indefinite acceptance during an outage; finite database capacity and later admission limits apply.

### Submission idempotency

`Idempotency-Key` is optional, opaque, case-sensitive, and limited to 1–128 bytes when present. Without it, each accepted POST creates a new job. In this single-tenant release, uniqueness is deployment-wide. Multi-tenancy would require a tenant-scoped unique constraint and authorization on reads.

Persist a versioned SHA-256 fingerprint of the normalized accepted request: job type, payload, and effective options after defaults. Normalize object key order and insignificant whitespace; preserve array order and JSON numeric tokens without lossy float conversion. Thus `1` and `1.0` may deliberately conflict. Compare fingerprints after a uniqueness conflict; equal content returns the existing job, different content returns `409`. The unique constraint, not a check-then-insert query, resolves concurrent submissions. Treat a missing key as SQL `NULL`.

Keep the key and fingerprint for the lifetime of the job. No automatic job/key deletion is included in the initial release, so deduplication has no expiry yet. Any later retention policy must state when keys can be reused.

### Handlers

Handlers are trusted Go code registered when workers start. They receive context, job ID, persisted attempt number, and immutable JSON payload, and return a JSON-serializable result or a classified error. Pass metadata explicitly so a handler can derive a stable external idempotency key from the job ID. Do not use the attempt number for effects that must deduplicate across retries.

API and workers use a shared job-type catalog and payload validation. All workers in the initial group support the same catalog. A worker encountering an unsupported type records a permanent failure with a clear diagnostic rather than spinning forever.

A handler must propagate context to I/O and check cancellation in CPU loops. A cancel function signals abandonment; it does not wait for work to stop. Therefore timeout is a cooperative contract, not a hard execution sandbox. See the [Go context contract](https://pkg.go.dev/context#CancelFunc).

## 5. Durable state and invariants

This is a logical schema, not a migration to copy without tests. Use UUID job IDs/lease tokens, `TIMESTAMPTZ` timestamps, constrained status values, foreign keys, and parameterized queries.

| Table | Required data and constraints |
| --- | --- |
| `jobs` | ID, kind, immutable payload, status, attempts, max attempts, scheduling generation, next run time, lease token/expiry, result, last error, nullable unique idempotency key, request fingerprint/version, created/updated/finished times. `0 <= attempts <= max_attempts`, `1 <= max_attempts <= 10`, generation starts at 1. |
| `job_attempts` | Job ID, attempt number, scheduling generation, lease token, worker ID, status, error code/summary, start/finish times. Unique `(job_id, attempt_number)`; positive attempt number. |
| `outbox` | ID, job ID, scheduling generation, available time, nullable publication time, creation time. Unique `(job_id, scheduling_generation)` and foreign key to job. This is retained dispatch intent, not a write-once event audit log. |

Attempt states: `running`, `succeeded`, `failed`, `timed_out`, and `lease_expired`. Record permanent/retryable classification separately from status. An attempt begins when its claim transaction commits, even if the process dies before invoking the handler. Redis delivery counts are not attempt counts.

Database constraints enforce valid values and row-local relationships: lease fields are both present only for `running`; terminal jobs have `finished_at`; finished attempts have `finished_at`. Multi-row invariants require transactions and integration tests:

1. Every new job and its initial dispatch intent commit together.
2. Every retry transition and its new dispatch intent commit together.
3. A claim increments attempts, creates exactly one attempt row, and assigns a fresh lease token atomically.
4. Only the current unexpired lease may commit a handler outcome. A token match alone after expiry is insufficient.
5. Job outcome and attempt outcome commit together. Retry scheduling is part of that transaction.
6. Every expired attempt is closed exactly once; an exhausted job reaches `dead` without requiring another successful claim.
7. Terminal jobs never become executable again in this release.
8. Repeated transport delivery alone neither increments attempts nor changes terminal state.

Add indexes for unpublished outbox rows ordered by `(available_at, id)`, queued jobs ordered by `(next_run_at, id)`, and running jobs ordered by `(lease_expires_at, id)`. The unique attempt index already supports job-prefix lookups; avoid a redundant standalone job ID index unless query plans justify it.

M02 implements this schema in [migration 00001](../migrations/00001_initial_schema.sql). Payload and result use PostgreSQL `json` to retain numeric spelling and apply serialized byte limits without `jsonb` reformatting. Fingerprints are 32-byte `BYTEA` values with a positive version. Non-queued jobs require at least one attempt, results belong only to successful jobs, and finish timestamps are absent for unfinished rows. Failed attempts require a separate `retryable` or `permanent` error class; running and successful attempts have none. Foreign keys do not cascade deletes. These constraints do not enforce immutable request data or cross-table transitions; those remain the responsibility of the upcoming store operations and their tests.

## 6. Job lifecycle and transaction protocol

```mermaid
stateDiagram-v2
    [*] --> queued: submission + outbox commit
    queued --> running: due generation claimed + attempt created
    running --> succeeded: valid lease + result commit
    running --> queued: retryable failure or expired lease / attempts remain
    running --> dead: permanent failure or attempts exhausted
    succeeded --> [*]
    dead --> [*]
```

For recovery, `running -> queued` first closes the expired attempt and creates the next generation's outbox row. A different transaction later claims that queued generation. There is no direct `running -> running` takeover.

### Submission and publication

1. Validate the request and idempotency key. In one PostgreSQL transaction, insert `jobs(status=queued, attempts=0, generation=1)` and its due outbox row, or resolve the idempotent replay. Commit before returning acceptance.
2. Dispatcher selects one due unpublished outbox row using `FOR UPDATE SKIP LOCKED` in a short transaction. Publish an envelope containing `schema_version`, `outbox_id`, `job_id`, and `scheduling_generation` with `XADD`.
3. Only after Redis reports success, set `published_at` and commit. A crash or uncertain response before that commit leaves the row eligible for republishing. Duplicate entries are expected.

For the first dispatcher, keep the row lock across one strictly bounded Redis call. This is an explicit simplicity tradeoff: Redis latency holds a database connection, so set network/transaction timeouts, use small batches, and back off outside transactions on failure. Never sleep while holding the transaction open. If measurements justify publish leases later, design their expiry and fencing separately. PostgreSQL documents `SKIP LOCKED` as appropriate for competing consumers of queue-like tables; it does not make PostgreSQL and Redis atomic. See [PostgreSQL locking clauses](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE).

### Claim and execution

1. Reserve worker capacity before reading or reclaiming a delivery. Validate the envelope.
2. Lock the job row in a short PostgreSQL transaction. Claim only if it is `queued`, its generation matches the delivery, `next_run_at` is due, and `attempts < max_attempts`.
3. Increment attempts, assign a fresh lease token/expiry, set `running`, and insert the attempt record in the same transaction. Invoke the handler only after a confirmed commit.
4. If the claim commit is ambiguous, read back the attempt/token and current lease before deciding whether execution is authorized. If that cannot be established, do not execute or acknowledge; recovery will close the attempt if necessary.
5. Run the handler outside database transactions. The timeout budget starts with the claim, not after unbounded buffering or setup. An already exhausted budget must not start useful work.
6. Commit success, retry, or permanent failure using a fresh bounded finalization context, not an already canceled handler context. Lock and verify status, attempt, generation, token, and unexpired lease; update the attempt and job atomically.
7. Acknowledge the delivery only after a confirmed durable resolution. On ambiguous completion, read state before retrying finalization; do not rerun the handler to resolve a commit error.

Use PostgreSQL time for scheduling and lease eligibility. Acquire the row lock, then evaluate current database time for the transition; do not use a transaction-start timestamp captured before a long lock wait. `now()` is fixed at transaction start, while `clock_timestamp()` returns actual current time. Keep transactions and lock waits bounded. See [PostgreSQL current date/time functions](https://www.postgresql.org/docs/current/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT).

Lease validity is checked at the serialized database transition under the row lock. It is not a guarantee that the commit response reaches the worker before the expiry timestamp. Recovery cannot replace that lease while the finalization transaction holds the lock.

### Delivery disposition

| Observed durable state | Worker action |
| --- | --- |
| Matching, due queued generation with budget | Claim transaction; execute only on success. |
| `succeeded` or `dead` | Acknowledge without invoking the handler. |
| Older generation than the job | Acknowledge; the newer transition already durably owns further work. |
| Current generation with an unexpired running lease | Do not execute and leave pending. Revisit with recovery; Redis ownership is not execution authority. |
| Current generation queued but not due | Leave pending; do not bypass the stored schedule. |
| Expired running lease | Invoke expired-attempt recovery; acknowledge the old delivery after the resulting retry/dead transaction is confirmed. |
| Database unavailable or outcome unknown | Do not execute or acknowledge. Back off. |
| Malformed envelope, impossible future generation, or confirmed nonexistent job | Do not execute. Record a bounded diagnostic/metric and acknowledge the unusable entry. Database lookup errors are not proof that a job is missing. |

Initialize the group at `0-0` with `MKSTREAM` so existing entries are eligible; tolerate an already-existing group. Consume new entries with `XREADGROUP ... >` and use bounded `XAUTOCLAIM` scans for pending work. Maintain the returned reclaim cursor across calls and revisit after a completed scan. These are distinct paths: new-message reads do not recover abandoned pending deliveries. See [group creation](https://redis.io/docs/latest/commands/xgroup-create/), [group reads](https://redis.io/docs/latest/commands/xreadgroup/), and [pending recovery](https://redis.io/docs/latest/commands/xautoclaim/).

### Failures and retry scheduling

Retryable failures include transient dependency errors, cooperative timeouts, and expired leases. Permanent failures include unsupported types, invalid persisted payloads, and deterministic invalid/oversized results. Recover handler panics at the invocation boundary, record a sanitized failure, and apply the bounded retry policy. Infrastructure failures before a claim do not consume an attempt; a committed claim always does.

For failed attempt number `n`, choose equal jitter:

```text
cap(n)   = min(60 seconds, 2 seconds * 2^(n - 1))
delay(n) = cap(n)/2 + uniform(0, cap(n)/2)
```

Only compute a retry when attempts remain. Persist the selected `next_run_at = database_time + delay` and set the new outbox row's `available_at` to the same value. Clear the lease, increment scheduling generation, and return the job to `queued` in that transaction. No sleeping worker owns the retry. Randomness is injectable in tests; the chosen timestamp survives restarts.

If no attempts remain or the failure is permanent, clear the lease and mark the job `dead` with the final error and finish time. PostgreSQL is the initial durable dead-letter store. A separate Redis dead-letter stream is unnecessary for inspection through the job/attempt endpoints.

## 7. Recovery, deadlines, and shutdown

### Two independent recovery paths

Pending-entry recovery finds deliveries whose consumers stopped acknowledging. It does not establish whether a database lease is expired. A worker can still be running while its Redis entry looks idle, so every recovered delivery must pass the PostgreSQL checks above.

Database reconciliation provides recovery even when Redis has lost the entry, stream, or consumer group. Run bounded scans with indexes, stable ordering, and row locking; tolerate multiple reconcilers:

1. **Expired running jobs:** lock the job and recheck expiry, close its current attempt as `lease_expired`, and perform the retry/dead transition. Do not filter out exhausted attempts before this scan; they still need finalization. Completion and expiry compete for the same row, so only one outcome can commit.
2. **Overdue queued jobs:** keep the current generation unchanged. If its retained outbox row is unpublished, leave publication to the dispatcher. If the row is published and both the job's due time and the publication are older than the repair grace period, reset `published_at` to `NULL` under lock. This re-arms the same dispatch instruction. A missing current-generation outbox row is repaired by an insert under the unique constraint and reported as an invariant violation.
3. **Republication:** the dispatcher publishes the re-armed row normally. There may already be a usable delivery in Redis; duplicate generation checks make this safe. Never reset attempts, move `next_run_at`, or advance generation merely because a queued delivery appears lost.

The retained outbox row is intentionally mutable: `published_at` means the latest recorded publication since its last re-arm, not proof of permanent broker possession. Keeping one row per job/generation bounds repair metadata. Lock order for transactions that touch multiple records is job, attempt, then outbox. The publisher locks only outbox rows and must not subsequently lock jobs, avoiding a reverse lock order.

Use a 120-second repair grace period and 5-second scan interval initially. These are tuning defaults, not recovery latency guarantees. A slow but healthy backlog can cause redundant publications; rate-limit and batch repairs, monitor their rate, and avoid repeatedly scanning only the first page. Recovery requires available dependencies, surviving PostgreSQL data, and sufficient processing capacity. Older queued messages remain usable because repair does not advance their generation.

Recreate a missing consumer group at `0-0`, then continue normal reads/recovery. Deleted stream entries may already be absent from the pending list; `XAUTOCLAIM` cannot recreate their payload. Its documented handling of deleted entries reinforces the need for database reconciliation. See [XAUTOCLAIM behavior](https://redis.io/docs/latest/commands/xautoclaim/).

### Initial timing and concurrency settings

| Setting | Initial value / rule |
| --- | --- |
| Handler timeout | 30 seconds from claim, cooperative. |
| PostgreSQL lease | 45 seconds from claim, leaving time for finalization. |
| Redis reclaim idle threshold | 60 seconds, greater than the normal execution/finalization envelope. |
| Attempts | Default 3; allowed range 1–10. |
| Worker concurrency | Start at 1; later make configurable with a bounded pool. |
| Read/reclaim batch | No greater than currently reserved execution capacity. |
| Shutdown grace | Initially 40 seconds, with container termination grace longer than that. |

Validate timing relationships at startup. These margins reduce unnecessary reclaims; correctness still comes from database conditions. Leases are not renewed in the initial release. Returning after the handler deadline is a timeout even if a handler reports success, and returning after lease expiry cannot commit an outcome.

On shutdown, stop intake/reclaim first, drain active work within the grace period, and give finalization a bounded context. Do not release a pool slot while its handler goroutine is still alive. If a handler ignores cancellation, it can occupy capacity until process exit; process supervision and lease recovery handle the abandoned attempt. Do not spawn replacements without limit. When finalization cannot be confirmed, leave the delivery unacknowledged and let the lease expire. Application retries and reconnects remain necessary after startup; container health checks alone do not handle runtime outages.

## 8. Reliability contract and limits

These guarantees are targets for the complete local release and apply only after the associated roadmap tests pass.

| Property | Promise and boundary |
| --- | --- |
| Durable acceptance | A successful initial `202` means job and outbox are committed in PostgreSQL. Durability is bounded by PostgreSQL storage/WAL configuration and its failure model, not by HTTP or Redis. |
| Eventual dispatch | Due committed work is republished until it can be processed, assuming dependencies recover, maintenance loops run, compatible workers exist, and capacity is sufficient. |
| At-least-once processing model | Publication, delivery, and handler attempts may repeat. Even a committed attempt can expire before the handler starts. No exactly-once handler execution or external-effect guarantee. |
| Claim exclusion | At most one current database execution lease per job. Atomic checks serialize claims; an old process may still be physically executing after expiry. |
| Outcome protection | Only the current valid lease can finalize. Completed job/attempt state resists stale writes and late acknowledgments. |
| Retry bounds | Committed attempts never exceed `max_attempts`; expired final attempts become `dead`. Delivery retries do not consume this budget. |
| Schedule safety | A handler is never authorized before the database due time for its generation. Dispatch/processing may occur later. |
| Transport-loss recovery | After reconciliation is implemented, surviving unfinished PostgreSQL jobs remain recoverable even if Redis loses transport state. This does not protect against loss of authoritative PostgreSQL data. |
| Ordering | No FIFO completion, strict dispatch ordering, or cross-job ordering guarantee. |
| Availability | Workers can scale horizontally. A single PostgreSQL or Redis instance is still a service dependency; local containers do not provide infrastructure failover. |

Example of the unavoidable external-effect window: a worker sends an email, then crashes before storing success. Recovery may send it again. The destination must deduplicate using a stable effect key, or participate in an appropriate transaction/outbox protocol. A UUID lease token protects QueueFlow's conditional writes; it is not a monotonically ordered fencing token understood by external systems.

Enable Redis AOF and a persistent volume in the local environment to reduce loss during ordinary restarts, but do not infer zero-loss transport durability from them. Different persistence policies have different loss windows. See [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/). PostgreSQL storage loss, backup restoration semantics, replicated failover, and regional disaster recovery require a separate deployment design.

## 9. Operations, observability, and retention

Configuration comes from validated environment variables with documented defaults and no committed real credentials. Bind local API ports to loopback initially and keep PostgreSQL, Redis, and metrics on the private Compose network. M02 additionally exposes PostgreSQL on loopback only (default `127.0.0.1:5433`) so host-run migration and integration-test commands can connect; it is not exposed on other host interfaces. Authentication/TLS, authorization, quotas, and a secrets strategy are explicit prerequisites for deployment outside this trusted local scope, not features implicitly supplied by the architecture diagram.

Emit structured logs with service, worker, job, attempt, generation, and outcome identifiers. Do not log complete payloads, credentials, or unbounded errors. Track accepted/completed/dead counts, attempt outcomes, handler duration, queue waiting time, end-to-end time, outbox age/backlog, expired leases, reclaimed entries, repair publications, and dependency failures. Use bounded labels such as handler kind and outcome; job IDs, tokens, and arbitrary error strings belong in logs, not metric labels.

Queue wait per attempt is claim time minus that generation's eligible time; end-to-end time is terminal time minus original acceptance time and includes backoff. Use PostgreSQL state for authoritative job counts. Redis pending counts measure delivery state, not the number of running jobs.

`XACK` removes pending-entry bookkeeping; it does not delete the underlying stream entry. See [XACK semantics](https://redis.io/docs/latest/commands/xack/). The local release retains stream entries and database history without automatic trimming or deletion, suitable for bounded learning workloads. Report storage growth during benchmarks. Before sustained operation, add an explicitly tested retention policy: do not blindly trim pending/unread entries, delete unfinished jobs, remove their recovery outbox rows, or expire idempotency keys without documenting the contract. A second consumer group would also require revisiting cleanup rules.

## 10. Acceptance evidence

Use real PostgreSQL and Redis for concurrency and transport tests. Unit mocks cannot prove lock, rollback, or consumer-group behavior. Introduce failpoints at transaction/publish/ack boundaries and use process termination for actual crash tests. Tests use isolated databases/stream names and bounded polling rather than relying on fixed sleeps.

| Scenario | Required observation |
| --- | --- |
| Concurrent identical idempotency keys | One job and initial outbox row; all successful responses reference that ID. Different normalized content yields `409`. |
| Redis offline during submission | Acceptance commits; due outbox remains recoverable and publishes after Redis returns. |
| Job/outbox transaction fails | Neither partial job nor partial dispatch intent persists. |
| Crash after `XADD`, before publication commit | Duplicate delivery is harmless; attempts increase only on valid claims. |
| Competing claims | One running attempt/lease for the current generation; no attempt-budget overrun. |
| Crash after claim, before handler | Attempt eventually expires and retries or dies according to its budget. |
| Crash after outcome commit, before `XACK` | Replay acknowledges without invoking the completed handler again. |
| Timeout or panic | Attempt is recorded, retry/dead policy applies, and worker capacity remains bounded. |
| Lease expires on final attempt | Attempt closes and job reaches `dead`, with no additional execution claim. |
| Stale worker finishes after takeover | Its database update affects no authorized outcome; newer state survives. External side effects remain a separate concern. |
| Old message arrives during/after retry delay | It cannot claim a newer generation; valid retry cannot start before its persisted due time. |
| Live lease or early delivery fails claim | Message remains recoverable; no unconditional acknowledgment. |
| PostgreSQL fails during finalization | No premature acknowledgment; ambiguous commits are resolved by durable state. |
| Delete a published entry / entire stream and group | Reconciliation republishes unfinished jobs, group initialization works, completed handlers are not rerun. |
| Concurrent reconcilers and publishers | One retained outbox row per generation; bounded duplicates and no lost retry transition. |
| SIGTERM / forced worker death | Graceful draining is bounded; unfinished claims recover after expiry. |
| 1,000 accepted jobs with injected failures | Every ID is accounted for as terminal or explicitly recoverable, with no silent disappearance. |

Benchmark only after these gates pass. Compare 1, 2, 4, and 8 worker processes under a fixed per-process concurrency, reporting total concurrency, workload, hardware, software versions, duration, throughput, p50/p95/p99 latency, error rate, and database/Redis utilization. Include both a low-cost handler and a slower handler to expose coordination versus execution costs. No throughput number or resume claim is valid until measured.
