# QueueFlow project specification

Status: M00–M02 and M07–M12 are implemented. The Go policy package, the PostgreSQL schema and migrations, the store's enqueue, claim, complete, fail, heartbeat, release, recovery, cancel, and retry operations, the HTTP API, the worker, the metrics, and the `queueflow` command pass unit and real-PostgreSQL integration tests, including a test that kills a worker process. The benchmark and chaos harness (M12) has measured throughput, latency, and recovery on one laptop; [benchmarks.md](benchmarks.md) records the results and what they do not show. Only the optional M13 remains. This document describes the intended system. A property is demonstrated only where a test or a recorded measurement shows it. See [ROADMAP.md](ROADMAP.md) for delivery and verification gates and [AGENTS.md](../AGENTS.md) for development conventions.

**Design change, 2026-12-08:** QueueFlow is now PostgreSQL-only. The earlier design delivered jobs through Redis Streams, with a transactional outbox and a dispatcher. Workers now claim jobs directly from PostgreSQL with `FOR UPDATE SKIP LOCKED`. One authoritative store removes the dual-write and transport-loss problems the outbox and reconciler existed to solve. The trade-off is that PostgreSQL carries all queue traffic. M12 measured that cost. With PostgreSQL limited to 4 CPUs, 4 workers used 3.2 of them and 16 used nearly all, and throughput did not rise past 4 workers ([benchmarks.md](benchmarks.md#where-the-time-goes)). The lease, attempt, and conditional-finalization rules below are unchanged from the earlier design.

## 1. Purpose and scope

QueueFlow is a durable, at-least-once background job queue written in Go on PostgreSQL. Applications enqueue jobs and get a durable job ID. They can enqueue inside their own database transaction, so a job commits or rolls back with the business change that caused it. Workers claim due jobs, run registered Go handlers, and record each attempt, its outcome, and retry schedules in PostgreSQL.

The project is also a learning exercise in Go, transactions, concurrency, failure recovery, and operations. Prefer small modules and explicit control flow. Every reliability claim must eventually have a reproducible failure test.

### Requirements

| ID | Requirement |
| --- | --- |
| F1 | Durably accept jobs, optionally inside the caller's transaction. |
| F2 | Return job status, bounded results, errors, and ordered attempt history. |
| F3 | Support optional submission idempotency; concurrent duplicates resolve to one job. |
| F4 | Claim due jobs by queue and priority, without double-claiming under concurrency. |
| F5 | Execute registered handlers with bounded worker concurrency and cooperative deadlines. |
| F6 | Retry transient failures with persisted backoff and jitter; stop at a finite attempt limit. |
| F7 | Recover jobs whose worker died or lost its lease, and preserve terminal failures for inspection. |
| F8 | Run locally with Docker Compose and verify behavior in GitHub Actions. |
| F9 | Expose structured logs, metrics, a CLI, and reproducible benchmarks and chaos tests. |

Exclusions for the initial release: arbitrary uploaded code, multi-tenancy, public unauthenticated hosting, strict FIFO execution, cron scheduling, workflows/DAGs, cancelling a running job, a dashboard, Kubernetes, and cloud deployment. Docker Compose is a local environment, not a high-availability deployment.

## 2. Architecture decisions

| Question | Decision and reason |
| --- | --- |
| Transport | PostgreSQL only. Workers claim with `FOR UPDATE SKIP LOCKED`, which PostgreSQL documents for queue-like tables with competing consumers. There is no second system whose state can disagree with the database. See [PostgreSQL locking clauses](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE). |
| Who owns a running job | The claim's `lease_token`, a fresh UUID per attempt, not the worker ID. A worker that loses a lease and later claims the same job again holds a different token, so it cannot finalize the earlier attempt by mistake. The worker ID is recorded on the attempt row for diagnosis. |
| Expired leases | Claims take only `queued` jobs. A separate recovery statement, which every worker runs (M10), closes an expired attempt as `lease_expired`, then retries or kills the job. Claiming never steals a `running` row. `SKIP LOCKED` lets recoverers run at once, so no leader election is needed. |
| State transitions | A trigger enforces the allowed job and attempt transitions. CHECK constraints validate one row's values but cannot compare old and new values. |
| Retry timing | Persisted on the job as `next_run_at`, computed with jittered exponential backoff. No sleeping worker owns a retry, and the chosen time survives restarts. |
| Waking idle workers | Polling, with `LISTEN/NOTIFY` on enqueue as an optional fast path (M10). Notifications are hints; correctness never depends on receiving one. M12 measured both sides: an idle worker starts a job in under 1 ms at the median, where polling once a second takes about half a second, and enqueuing under load is about a third as fast, because each notifying commit takes a database-wide lock and each notification wakes every idle worker. |
| Transactional enqueue | `EnqueueTx` inserts into the caller's transaction. It replaces the outbox's purpose: a job and the business change that caused it commit together. |
| Lease time | PostgreSQL's clock. Every eligibility and expiry check uses `clock_timestamp()` after the row lock is held, not a worker's clock or a transaction-start timestamp. |

## 3. Components and boundaries

```mermaid
flowchart LR
    App[Application] -->|Enqueue / EnqueueTx / read| P[(PostgreSQL)]
    C[HTTP client] -->|Submit / poll| A[Go HTTP API]
    A -->|Enqueue / read| P
    W[Go workers] -->|Claim / heartbeat / complete / fail| P
    R[Reaper] -->|Close expired attempts| P
```

| Component | Owns |
| --- | --- |
| PostgreSQL | Authoritative job state, immutable request data, attempts, leases, retry schedules, dead-letter records. |
| `internal/store` | SQL and transaction boundaries for enqueue, claim, heartbeat, complete, fail, and recovery. |
| `internal/jobs` | Domain types, validation, and retry policy, independent of storage. |
| Worker pool | Bounded claiming and execution, heartbeats, handler invocation, graceful shutdown. |
| Reaper | Closes expired attempts and retries or kills their jobs. Any worker may run it; an advisory lock keeps one sweep at a time. |
| HTTP API (M09) | HTTP validation and submission/status endpoints over the same store operations. It also serves queue depth at `/metrics` (M11). |
| CLI (M11) | `queueflow enqueue`, `stats`, `inspect`, `retry`, `cancel`, and `migrate`, over the same store operations. It connects to PostgreSQL directly. |
| `internal/metrics` (M11) | Counters, histograms, and scrape-time gauges, written in the Prometheus text format. It knows nothing about jobs. |
| `internal/bench` (M12) | The benchmark and the chaos run. It drives real workers against a PostgreSQL of its own, and checks after every run that each job ran the number of times it should have. Nothing else imports it. |

Use the standard library (`net/http`, `context`, `encoding/json`, `log/slog`) and `pgx/v5`, with Goose for migrations. Add a dependency only for a current need and explain it. Planned structure; create directories only when they acquire real code:

```text
cmd/{migrate,worker,api,queueflow,bench}   configuration, wiring, process lifecycle
internal/jobs                              domain types, validation, retry policy
internal/store                             PostgreSQL queries and transaction boundaries
internal/worker                            claim loop, heartbeats, lease recovery, shutdown
internal/api                               HTTP transport (M09)
internal/cli                               the queueflow command (M11)
internal/metrics                           metric types and the Prometheus text format (M11)
internal/logging                           the JSON logger every command uses (M11)
internal/bench                             benchmark, chaos run, and report (M12)
migrations                                 ordered SQL schema changes
tests/integration                          real PostgreSQL and process-failure tests
docs                                       specifications, results, operating notes
```

## 4. Job contract

### Enqueue

`Enqueue(ctx, queue, kind, payload, options)` and `EnqueueTx(ctx, tx, ...)` insert a `queued` job and return its ID. Options are priority, a run-at time for delayed jobs, `max_attempts`, and an idempotency key.

- Omitted `max_attempts` defaults to 3. An explicit value must be from 1 to 10, counting the first attempt, so explicit zero is invalid (`jobs.ResolveMaxAttempts`).
- Payloads and results are JSON of at most 64 KiB. Stored error summaries are at most 4 KiB and error codes at most 128 bytes. Before storing error text, invalid UTF-8 becomes U+FFFD, NUL bytes are removed, and the text is cut at a character boundary, so a failure is never lost because its message could not be stored. Large inputs and results belong in external storage referenced by an ID.
- A queue name is 1 to 128 bytes, compared byte for byte (`COLLATE "C"`). The default queue is `default`.
- Priority is a `SMALLINT`; higher runs first. Ordering is best effort, by `priority DESC, next_run_at, id`. There is no strict FIFO guarantee under concurrency.

- The payload must be one JSON value in valid UTF-8, with no repeated object keys. Different parsers pick different winners for a repeated key, so such a payload has no single meaning. The payload is stored exactly as submitted. A kind is 1 to 128 bytes.

**Idempotency (decided in M08).**
- **The key.** It is optional, opaque, case-sensitive, and 1 to 128 bytes. It is unique within its queue, enforced by a partial unique index on `(queue, idempotency_key)`.
- **The fingerprint.** Each job stores a version-1 SHA-256 fingerprint of what it will do: its kind, payload, priority, effective `max_attempts`, and `run_at` when one was given.
  - The payload is hashed in canonical form: object keys sorted byte-wise and no insignificant whitespace.
  - Numbers keep their spelling exactly as written, so `1` and `1.0` differ.
  - `run_at` is hashed in UTC at microsecond precision.
- **Repeats.** A repeat with the same key and fingerprint returns the existing job (`Existing`, HTTP `200`). The same key with different content returns `ErrIdempotencyConflict` (HTTP `409`) and inserts nothing.
- **Why keep the conflict check.** The improvement spec proposed always returning the existing ID. That would hide a client bug that reuses a key for different work.
- **Concurrent submissions.** `INSERT ... ON CONFLICT DO NOTHING` resolves them, not a check-then-insert query. Inside `EnqueueTx`, a conflict raises no SQL error, so the caller's transaction stays usable.
- **Lifetime.** Keys and fingerprints last as long as the job. A finished job still owns its key.

### Handlers

Handlers are trusted Go code registered when workers start. They receive a context, the job ID, the persisted attempt number, and the immutable JSON payload. They return a JSON-serializable result or a classified error (retryable or permanent). Pass metadata explicitly, so a handler can derive a stable external idempotency key from the job ID. Don't use the attempt number for effects that must deduplicate across retries.

A handler must propagate its context to I/O and check cancellation in CPU loops. Cancellation is cooperative: a cancel function signals abandonment but cannot stop the code. See the [Go context contract](https://pkg.go.dev/context#CancelFunc). The worker cancels a handler's context when its lease is lost or the process shuts down.

### HTTP API (M09)

`cmd/api` serves these endpoints. It listens on `QUEUEFLOW_HTTP_ADDR`, default `127.0.0.1:8080`.

| Endpoint | Contract |
| --- | --- |
| `POST /v1/jobs` | Body: `{"kind", "payload", "queue"?, "priority"?, "run_at"?, "max_attempts"?}`, plus an optional `Idempotency-Key` header. Returns `202 Accepted` with `{"job_id", "status"}` and a `Location` header, only after the job commits. A matching idempotent replay returns `200 OK` with the job's current status. |
| `GET /v1/jobs/{id}` | Queue, kind, state, priority, attempt count and limit, next run time, created, updated and finished times, the result when successful, and the last error. A job that was retried has `retried_as`, the ID of the job that replaced it, and that job has `retry_of` (M11). Unknown or malformed ID: `404`. |
| `GET /v1/jobs/{id}/attempts` | Attempts in order, with status, worker ID, error class, code and summary, and times. There are at most ten, so no pagination. Unknown job: `404`. |
| `GET /healthz` | `200` while the process serves. It does not check PostgreSQL, because a database outage should take an instance out of rotation, not restart it. |
| `GET /readyz` | `200` when PostgreSQL answers within 2 seconds and has every migration the binary embeds; otherwise `503`. |
| `GET /metrics` | Queue depth by queue and state in the Prometheus text format, read from PostgreSQL for each request (M11). `500`, with no metrics, when it cannot be read. See [section 8](#8-operations-observability-and-retention). |

**Request rules:**
- `Content-Type` must be `application/json`, or the response is `415`.
- The body is at most 72 KiB (a 64 KiB payload plus the other fields), or the response is `413`.
- The body must be one JSON object with no duplicate keys at any depth, no unknown fields, and no trailing content. An explicit `null` is rejected rather than treated as omitted. Types must be exact: a priority of `"1"` and a `max_attempts` of `2.5` are both rejected.
- The payload must match its kind in the [job catalog](../internal/catalog).
- `kind` names the handler. The Redis-era draft called it `type`.

**Error codes:**
- `400`: a malformed body.
- `413`: the body or the payload is too large.
- `415`: the wrong content type.
- `422`: an unsupported kind, an invalid payload for the kind, an invalid option, or an invalid idempotency key.
- `409`: an idempotency conflict.
- `500`: the outcome is unknown; retry with the same key.

**Responses:**
- Errors are `{"error": {"code", "message"}}` with a stable code. The cause is logged, never returned.
- Timestamps are UTC RFC 3339.
- Lease tokens, fingerprints, and payloads are never returned: a lease token authorizes finalization.

A lost response, or a `500`, may still mean the job exists, so clients retry with the same idempotency key, not a fresh one.

### Operator actions (M11)

`Store.Cancel`, `Store.Retry`, and `Store.Stats` are what the `queueflow` command calls. The HTTP API does not expose cancel or retry: it has no authentication, and both change other clients' jobs.

- **Cancel** moves a `queued` job to `cancelled`, including a job waiting out its backoff after a failed attempt. A running or finished job is refused with `ErrNotCancellable`, and the error names its status. Cancelling a running job stays out of scope (section 1).
  - The statement locks the job's row, then updates it only if it is still `queued`. A claim and a cancel that race are serialized by that lock: exactly one wins, and the loser is told.
- **Retry** runs a `dead` or `cancelled` job again by inserting a copy: the same queue, kind, payload, priority, and `max_attempts`, zero attempts, due now. Other states are refused with `ErrNotRetryable`.
  - The finished job is not modified, so invariant 5 (terminal jobs never become runnable again) holds and its attempts stay on record.
  - The copy's `retry_of` column holds the source's ID. A unique partial index on `retry_of` allows one retry per job. A second request, or a concurrent one, returns the existing copy (`Existing`). To run the work a third time, retry the copy.
  - The copy has no idempotency key. The source keeps its key, so a client that resubmits with it still gets the source job, and the key's uniqueness is not disturbed.
  - A retry notifies listening workers when the store is configured to notify.
- **Stats** counts each queue's jobs by state in one query, plus how many queued jobs are due and how long the oldest due job has waited. It reads every row of `jobs`; see the limits in [results.md](results.md).

## 5. Durable state and invariants

| Table | Required data and constraints |
| --- | --- |
| `jobs` | ID, queue, kind, immutable payload, status, priority, attempts, max attempts, scheduling generation, next run time, lease token and expiry, result, last error, nullable unique idempotency key, request fingerprint and version, created, updated, and finished times, and `retry_of`, the nullable and unique ID of the job this one retries (M11). `0 <= attempts <= max_attempts`, `1 <= max_attempts <= 10`. |
| `job_attempts` | Job ID, attempt number, scheduling generation, lease token, worker ID, status, error class/code/summary, start and finish times. Primary key `(job_id, attempt_number)`. |

Job states: `queued`, `running`, `succeeded`, `dead`, and `cancelled`. A delayed retry stays `queued` with a future `next_run_at`. Attempt states: `running`, `succeeded`, `failed`, `timed_out`, and `lease_expired`; the error class (retryable or permanent) is recorded separately. An attempt begins when its claim commits, even if the worker dies before calling the handler.

`scheduling_generation` counts how many times the job has been scheduled. It starts at 1, increases when a failure or recovery schedules another attempt, and is copied onto each attempt row. With no message transport it no longer guards deliveries; it remains a record of scheduling history.

Constraints enforce values and row-local relationships: lease fields are present exactly when `running`, terminal jobs have `finished_at`, results belong only to succeeded jobs, and failed attempts have an error class. A trigger enforces transitions:

| Table | Allowed transitions | Everything else |
| --- | --- | --- |
| `jobs` | `queued → running`, `queued → cancelled`, `running → succeeded`, `running → queued` (retry), `running → dead` | Rejected. `succeeded`, `dead`, and `cancelled` are final. |
| `job_attempts` | `running → succeeded`, `failed`, `timed_out`, or `lease_expired` | Rejected. A finished attempt is final. |

A new job must be `queued`, and a new attempt must be `running`. The triggers run after the row is written, so `NOT NULL` and CHECK errors are reported first. A violation raises SQLSTATE `23514` (check_violation), like a CHECK constraint, with the constraint name `jobs_status_transition` or `job_attempts_status_transition`.

Multi-row invariants need transactions and integration tests:

1. A claim moves the job to `running`, increments `attempts`, assigns a fresh lease token and expiry, and inserts exactly one `running` attempt row, all atomically.
2. Only the current, unexpired lease can record an outcome. A matching token after expiry is not enough.
3. A job's outcome and its attempt's outcome commit together, and retry scheduling is part of that transaction.
4. Every expired attempt is closed exactly once, and an exhausted job reaches `dead` without another claim.
5. Terminal jobs never become runnable again in this release.
6. Committed attempts never exceed `max_attempts`.

Indexes: `(queue, priority DESC, next_run_at, id) WHERE status = 'queued'` for claims, and `(lease_expires_at, id) WHERE status = 'running'` for lease recovery. Payload and result use `json`, not `jsonb`, to keep the submitted numeric spelling and apply byte limits without reformatting. Foreign keys do not cascade deletes.

## 6. Lifecycle and transaction protocol

```mermaid
stateDiagram-v2
    [*] --> queued: enqueue commits
    queued --> running: claim + attempt row
    queued --> cancelled: cancel before running
    running --> succeeded: valid lease + result
    running --> queued: retryable failure or expired lease, attempts remain
    running --> dead: permanent failure or attempts exhausted
    succeeded --> [*]
    dead --> [*]
    cancelled --> [*]
```

### Claim

One statement claims a batch of at most 100 jobs for one queue and records the attempts:

1. Select up to `limit` rows that are `queued`, in the queue, due (`next_run_at <= clock_timestamp()`), and below their attempt limit. Order by `priority DESC, next_run_at, id`, with `FOR UPDATE SKIP LOCKED`, so concurrent claimers skip each other's rows instead of waiting.
2. Set them `running`, increment `attempts`, assign `lease_token = gen_random_uuid()` and `lease_expires_at = clock_timestamp() + lease`.
3. Insert one `running` attempt row per job with the attempt number, generation, token, and worker ID.

The worker runs a handler only after the claim commits. If the commit outcome is unknown, it must not run the job; the lease expires and lease recovery closes the attempt.

**A claim can briefly lock a row it does not take (M12).** A claim reads the queue as it was when the statement began. If another worker claims a row after that and commits before this claim reaches it, nothing holds the row any more, so `SKIP LOCKED` does not skip it. PostgreSQL locks the row's newest version, checks the conditions again, finds the job `running`, and leaves it out of the result. The lock stays until the claim commits, and the owner's `Complete` waits for it. No job is ever given to two workers; the cost is time, and it grows with the number of claim loops. `TestAClaimThatLosesARowKeepsItLockedUntilItCommits` reproduces it, and [benchmarks.md](benchmarks.md#4-completions-wait-behind-other-workers-claims) measures it.

### Complete and fail

Both run in one short transaction. It first locks the job row with `SELECT ... FOR UPDATE`, if `status = 'running'` and the lease token matches. The job `UPDATE` that follows also requires `lease_expires_at > clock_timestamp()`. It runs while this transaction holds the lock, so expiry is measured after the lock is granted. That needs a separate statement: PostgreSQL evaluates a locking statement's `WHERE` clause before waiting for the lock, and evaluates it again only if the blocking transaction changed the row. If any check fails, the caller gets `ErrLeaseLost` and nothing changes: another attempt now owns the job, or recovery already closed this one. The job and its current attempt update together, and the transaction checks affected rows.

- **Complete:** the job becomes `succeeded` with its result. The attempt becomes `succeeded`.
- **Fail, retryable, attempts remaining:** the job returns to `queued` with `next_run_at = clock_timestamp() + backoff`, the next scheduling generation, and `last_error`. The attempt becomes `failed`.
- **Fail, permanent or exhausted:** the job becomes `dead` with `last_error` and `finished_at`. The attempt becomes `failed`.

Use a fresh bounded context for finalization, not a handler context that may already be cancelled. Never run handlers or sleep inside a transaction. Lock order is the job row, then its attempt row.

**Backoff:** full jitter, `delay = random[0, 1) × min(cap, base × 2^attempts)`, where `attempts` counts attempts made so far. The defaults are base 1 second and cap 10 minutes, both configurable. Randomness is injectable so tests can check the bounds. Full jitter spreads retries of jobs that failed together, at the cost of sometimes retrying almost at once.

### Leases, heartbeats, and recovery (M10)

- **Heartbeat:** while a handler runs, the worker extends `lease_expires_at` every lease/3. Like finalization, the heartbeat locks the row first, then requires its token and an unexpired lease, so an expired lease is never extended. If the heartbeat finds the lease lost, the worker cancels the handler's context.
- **Local deadline:** if heartbeats cannot get through, the worker cancels the handler one lease after it sent the last successful heartbeat (or the claim). The database set that expiry later, when the statement ran, so the local deadline is never later than the real one.
- **After a lost lease:** if the handler fails, the worker records nothing, and recovery records the attempt as `lease_expired`. If it succeeds anyway, the worker still calls `Complete`, which commits only if the lease really still holds.
- **Recovery:** every worker periodically runs one statement that locks running jobs whose lease has expired, with `FOR UPDATE SKIP LOCKED`. It closes each attempt as `lease_expired`, then returns the job to `queued`, due at once, or marks it `dead` if attempts are exhausted. "Due at once" sets `next_run_at` to the time of recovery, so the job goes behind jobs of its priority that were already due (see Ordering in §7). Skipping locked rows means recovery never waits for a job being heartbeated or finalized, and concurrent recoverers take different rows. Completion and recovery compete for the same row lock, so only one outcome commits.
- **Graceful shutdown:** stop claiming, but let a claim already sent finish. Running handlers then get a drain timeout to finish normally. After it, they are cancelled, and each job a handler gives back is released (`Store.Release`): the attempt is closed as a retryable `worker_shutdown` failure, and the job returns to `queued`, due at once. The attempt counts toward `max_attempts`. A handler that ignores cancellation is reported; its heartbeat stops, so lease expiry recovers its job.
- **Panics:** recovered at the handler boundary and recorded as a retryable failure with code `panic`. The stack goes to the log, not the database.
- **Unknown kinds:** a permanent failure with code `unsupported_kind`. It means the API runs a newer catalog than the worker, so deploy workers before the API that accepts a new kind.
- **Notifications:** with `store.WithNotify`, the insert statement also calls `pg_notify('queueflow_jobs', queue)`. The notification is delivered only if the insert commits. Workers `LISTEN` before their first claim and still poll; retries, releases, and recoveries are found by polling.

Lease validity is checked at the serialized database transition under the row lock. It does not guarantee the commit response reaches the worker before expiry. A worker that loses its lease may still be running its handler, and its external side effects can repeat (see §7).

## 7. Reliability contract and limits

These are targets for the complete local release. Each applies only after the matching roadmap tests pass.

| Property | Promise and boundary |
| --- | --- |
| Durable acceptance | A returned job ID means the job committed in PostgreSQL, bounded by PostgreSQL's storage and WAL configuration. |
| At-least-once processing | A job may run more than once if a worker dies or loses its lease mid-job. Handlers must be idempotent. There is no exactly-once execution or external-effect guarantee. |
| Claim exclusion | At most one current lease per job. A worker whose lease expired may still be physically running. |
| Outcome protection | Only the current, unexpired lease can finalize. Late or stale workers cannot overwrite a newer outcome. |
| Retry bounds | Committed attempts never exceed `max_attempts`, and expired final attempts become `dead`. |
| Schedule safety | A job is never claimed before its `next_run_at`. It may run later. |
| Ordering | Best effort by priority, then due time. No FIFO completion or cross-job ordering guarantee. A recovered or released job becomes due when it is returned, so it waits behind the backlog of its priority. In the M12 chaos runs that was a median of 41 to 55 s behind a backlog that took about 100 s to drain, and under 2 s with handlers free. A job that kills its worker every time therefore cannot hold the front of the queue. |
| Availability | Workers scale horizontally. One PostgreSQL instance is still a single dependency; local containers provide no failover. |
| Clock | Leases are measured on PostgreSQL's wall clock (`clock_timestamp()`). If that clock is stepped forward, leases expire early and running jobs are recovered and run again, which at-least-once allows. If it is stepped back, recovery of a crashed worker's job is delayed by the size of the step. |

Example of the unavoidable window: a worker sends an email, then crashes before recording success. Recovery may send it again. The destination must deduplicate using a stable effect key, such as one derived from the job ID. A UUID lease token protects QueueFlow's own conditional writes; it is not an ordered fencing token that external systems understand.

## 8. Operations, observability, and retention

Configuration comes from validated environment variables with documented defaults and no committed real credentials. PostgreSQL listens on loopback only (default `127.0.0.1:5433`). Authentication, TLS, authorization, quotas, and a secrets strategy are prerequisites for any deployment outside this trusted local scope.

**Logs.** Every command logs JSON lines with `log/slog`, at the level in `QUEUEFLOW_LOG_LEVEL` (default `info`), with times in UTC. A worker logs one line per finished attempt, with the job ID, kind, attempt number, worker ID, queue, and duration. The API logs each accepted job with its ID. Do not log full payloads, results, credentials, or unbounded errors.

**Metrics (M11).** The format is the Prometheus text format, version 0.0.4, written by `internal/metrics`. `client_golang` was not added: the format for counters, gauges, and histograms is small, and the tests check the output with Prometheus's own parser, which is a test-only dependency.

| Metric | Labels | Served by |
| --- | --- | --- |
| `queueflow_jobs_processed_total` | `queue`, `kind`, `outcome` | worker |
| `queueflow_job_wait_seconds` (histogram) | `queue` | worker |
| `queueflow_handler_duration_seconds` (histogram) | `queue`, `kind` | worker |
| `queueflow_claim_batch_size` (histogram) | `queue` | worker |
| `queueflow_leases_recovered_total` | `result` | worker |
| `queueflow_queue_jobs` (gauge) | `queue`, `state` | API |

- **Bounded labels.** Every label takes its values from a fixed set: the worker's one queue, the catalog's kinds plus `other` for any kind the catalog lacks, six outcomes, two recovery results, and five states. Job IDs, worker IDs, and error text belong in logs. Every worker series is created at zero at startup, so the set of series never changes while the worker runs.
- **Outcomes** are `succeeded`, `retried`, `dead`, `released`, `lease_lost`, and `error`. A job that fails twice and then succeeds counts three attempts.
- **Wait time** is measured in the claim statement, as PostgreSQL's clock minus the job's `next_run_at`. For a job with no delay it is the enqueue-to-start time. For a retry it is the time since the backoff ended.
- **Queue depth** describes the database, not a process, so the API reports it and each worker reports only its own activity. The API reads it at each scrape. `queueflow_queue_jobs` has one series per state for every queue that has a job, so a queue name that clients choose freely adds series. Queue names are for operators to choose, not end users.
- **Failure.** If a collector fails, the whole scrape fails with `500`. A page that silently lacked a metric would read as a zero.
- **Where they are served.** The API serves `GET /metrics` on its own listener. A worker serves it only when `QUEUEFLOW_METRICS_ADDR` is set, because several workers on one host cannot share a default port. Neither has authentication.

The local release keeps all job and attempt history. Before sustained operation, add a tested retention policy that deletes succeeded jobs in batches. That policy must state what happens to idempotency keys of deleted jobs.

## 9. Acceptance evidence

Use real PostgreSQL for concurrency and recovery tests; mocks and SQLite cannot show lock, rollback, or `SKIP LOCKED` behavior. Use isolated schemas, deterministic barriers, and bounded polling, not fixed sleeps. Kill real processes for crash tests.

| Scenario | Required observation |
| --- | --- |
| Concurrent claimers | 8 claimers over 10,000 jobs claim every job exactly once; each claim has exactly one attempt row. |
| Delayed job | Not claimed before its `next_run_at`. |
| Wrong or expired lease | Complete and fail return `ErrLeaseLost` and change nothing. |
| Retry to dead | Retryable failures stop at `max_attempts`; a permanent failure stops at once. |
| Finalization failure | A rollback leaves job and attempt consistent, with no partial outcome. |
| Illegal transition | The database rejects it even when issued as raw SQL. |
| Concurrent idempotent enqueue | One job; every caller gets its ID. Different content under the same key conflicts. |
| Transactional enqueue | A rolled-back caller transaction leaves no job. |
| Worker killed after claim | The attempt expires and the job retries or dies according to its budget. |
| Lease expires on the final attempt | The attempt closes and the job reaches `dead` with no further claim. |
| Stale worker finishes after takeover | Its update affects nothing; the newer attempt's state survives. |
| SIGTERM | Draining is bounded; unfinished jobs return to `queued`. |
| Repeated `kill -9` of worker processes (M12) | Every job reaches `succeeded`; every attempt that did not succeed and every extra run is explained by a recorded kill. Observed in 10 runs of 50,000 jobs with 132 kills, and in 10 runs with 94 kills and handlers to spare. |
| A run of the benchmark (M12) | The handler's own count shows every job ran exactly once, every job is `succeeded`, and the queue recorded one attempt per job. Five planted bugs each made the check fail. |
| A flaky job, traced (M11) | The job's ID finds its log lines; their attempt numbers and worker ID match its attempt rows; the counters show its retries and its success. |
| Metric labels (M11) | The set of series is the same before and after jobs run, including a job of an unknown kind. |
| Cancel races a claim (M11) | Each job is claimed or cancelled, never both, and each caller is told which. |
| Concurrent retries of one job (M11) | One copy exists; every caller gets its ID. |

Benchmark only after these gates pass. Report workload, worker and batch configuration, hardware, software versions, how PostgreSQL was hosted, throughput, p50/p95/p99 latency, and failures. Run each configuration three times and report the median and range. No throughput number is valid until it has been measured.

**Measurements (M12).** [benchmarks.md](benchmarks.md) is the record, and the raw results are in [`docs/bench/`](bench/). A number about QueueFlow's speed belongs in a document only if a result file there holds it, together with the commit, the hardware, and the PostgreSQL setup it was measured on. Every benchmark run ends with a correctness check, and a run that fails it is not a result. The check counts handler runs in the handler, because the queue's own rows cannot show a handler that ran twice or not at all.
