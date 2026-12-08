# Results log

One entry per milestone. Each entry records what was built, the evidence that it works (commands
and their output), and a "What changed and why" section: the design choices, the alternatives,
the failure modes handled, and three interview questions. Numbers here come from commands that
were actually run. Performance numbers wait for the benchmark harness in M12.

The log starts at M07, when the PostgreSQL-only plan began. Evidence for M00–M02 is in the
[roadmap](ROADMAP.md).

---

## M07: Claim, complete, fail (2026-12-08)

### Result

- Workers can claim due jobs from a queue in batches. Concurrent claimers never receive the same
  job. 8 concurrent claimers over 10,000 jobs claimed each job exactly once, with one attempt row
  per claim.
- `Complete` and `Fail` record an outcome only for the current, unexpired lease. Any other call
  gets `ErrLeaseLost` and changes nothing. That covers a wrong token, a stale earlier attempt, a
  repeated call, and an expired lease.
- Retryable failures go back to `queued` with a persisted full-jitter backoff. They stop at
  `max_attempts` with the job `dead`. A permanent failure makes the job `dead` at once.
- PostgreSQL rejects illegal state transitions even when they come as raw SQL.
- No worker process, enqueue API, or lease recovery exists yet (M08 and M10). Tests insert jobs
  with SQL.

### Setup

| Item | Value |
| --- | --- |
| Code | commit `4cb14af` on branch `improvements`. One documentation file, `AGENTS.md`, had an uncommitted edit during the run. No code did. |
| Run | 2026-12-08 02:38 UTC |
| Machine | Apple M2, 8 cores, 8 GB RAM, macOS 27.0 |
| PostgreSQL | 18.7 (Debian build, pinned image digest), in Docker Compose on the same machine. Docker Engine 29.8.0; the Docker Desktop VM has 8 CPUs and 4,106,604,544 bytes of memory. |
| Go | 1.27.4 darwin/arm64 |

### Evidence

Every command below passed at `4cb14af`. Run them from the repository root with `.env` loaded and
`QUEUEFLOW_TEST_DATABASE_URL="$DATABASE_URL"`:

```sh
gofmt -l .                       # printed nothing
go vet ./...
go vet -tags=integration ./...
go test -count=1 ./...
go test -race -count=1 ./...
go build ./...
go test -tags=integration -count=1 -timeout=2m ./tests/integration/...
go test -race -tags=integration -count=1 -timeout=2m ./tests/integration/...
```

- **Unit tests.** `go test -v ./internal/...` reports 70 passing tests and subtests. They cover
  backoff bounds, error classes, error-text cleaning, queue names, status values, attempt limits,
  and claim, complete, and fail input checks.
- **Integration tests.** All 24 top-level tests pass, 12 of them new in M07:
  - [`claim_test.go`](../tests/integration/claim_test.go) holds the new tests.
  - The M02 tests now reach each state through legal transitions and no longer use the outbox.
- **Concurrent claim run.** In the race-enabled run, the eight claimers took 1,200, 1,188, 1,275,
  1,175, 1,262, 1,300, 1,225, and 1,375 jobs (total 10,000).
  - Every claimer did real work, so the test exercised contention, not one claimer doing
    everything.
  - These counts change from run to run. They are not a throughput measurement.
- **Upgrade from M02.** This one-off check ran in a scratch schema that was then dropped.
  1. The M02 code (`c1a4d4e`) applied migration 00001.
  2. The check inserted queued, running, succeeded, and dead jobs, an attempt row, and an outbox row.
  3. The current code applied 00002 (1 migration), and a rerun applied 0.
  4. Every job kept its state and got `queue = default` and `priority = 0`.
  5. The outbox table was gone, and `jobs_claim_idx` had replaced `jobs_queued_due_idx`.
  6. The carried-over running job could still move to `succeeded` under the new trigger.
- **The tests catch real bugs.** Two bugs were injected by hand into the code that became
  `4cb14af`, then removed:
  - Deleting `FOR UPDATE SKIP LOCKED` from the claim made the concurrency test fail with
    `job ... claimed by both claimer-2 and claimer-5`.
  - Deleting the expiry condition from finalization made the expired-lease test fail with
    `Complete error = <nil>, want ErrLeaseLost`.

Your local Compose database still has only migration 1. `go run ./cmd/migrate` upgrades it.

### What changed and why

**Problem.** After M02 the database could store jobs, but nothing could take one, run it, or
record what happened. M07 adds the three operations every worker needs. The database has to
guarantee their correctness, because many workers will call them at once.

**What was added.**
- [`migrations/00002_postgres_only_claims.sql`](../migrations/00002_postgres_only_claims.sql):
  - Drops the unused outbox.
  - Adds `queue` and `priority`, and adds the `cancelled` state.
  - Adds the claim index `(queue, priority DESC, next_run_at, id) WHERE status = 'queued'`.
  - Adds the transition triggers.
- [`internal/store/claim.go`](../internal/store/claim.go): `Claim`.
- [`internal/store/finalize.go`](../internal/store/finalize.go): `Complete` and `Fail`.
- [`internal/store/store.go`](../internal/store/store.go): `Store`, `Lease`, `ErrLeaseLost`, and
  the transaction helper.
- [`internal/jobs`](../internal/jobs): the `cancelled` status, queue names, error classes and
  error-text limits, and [`backoff.go`](../internal/jobs/backoff.go).

**Decisions and alternatives.**

- **The claim is one SQL statement.** A `FOR UPDATE SKIP LOCKED` select feeds an `UPDATE`, which
  feeds an `INSERT` of the attempt rows. The three steps commit together or not at all, in one
  round trip.
  - Alternative: select, then update, inside an explicit transaction. That costs extra round trips
    and holds row locks while they happen.
  - Alternative: `UPDATE ... WHERE id IN (subquery)`. It works, but the CTE (`MATERIALIZED`) makes
    "lock this set once" explicit.
  - Alternative: one advisory lock per job. It adds a second locking system that must be released
    correctly.
  - The attempt row is written by the claim, not by the worker later. A worker that dies right
    after claiming still leaves a record that the attempt began.

- **`SKIP LOCKED`, not a plain `FOR UPDATE`.** Both are correct. With a plain `FOR UPDATE`, a
  claimer that reaches a locked row waits, then re-checks the row, finds it already `running`, and
  drops it. Claimers would queue behind each other and get short batches. `SKIP LOCKED` lets each
  claimer take the next free rows. The cost is that ordering is best effort, not strict FIFO, and
  the spec says so.

- **A lease token, not a worker ID, authorizes finalization.** The improvement spec proposed
  `locked_by = workerID`. That fails in this sequence:
  1. Worker W claims job J.
  2. W stalls, and its lease expires.
  3. Recovery returns J to the queue.
  4. W claims J again.
  5. W's first, stale goroutine finishes and calls `Complete`.

  `locked_by = W` still matches at step 5, so the stale attempt would overwrite the new one. Each
  claim gets a fresh `gen_random_uuid()` token, so the stale call's token no longer matches. The
  worker ID is still stored on the attempt row for diagnosis.

- **The expiry check runs after the row lock is held, in its own statement, using PostgreSQL's
  clock.**
  - `Complete` and `Fail` first lock the job with `SELECT ... FOR UPDATE`, by status and token.
    The job `UPDATE` then also requires `lease_expires_at > clock_timestamp()`.
  - It has to be a second statement. PostgreSQL evaluates a locking statement's `WHERE` before
    waiting for the lock. It re-evaluates it only if the blocking transaction changed the row. If
    the blocker only locked the row, or rolled back, a long lock wait could let an expired lease
    through.
  - `clock_timestamp()` is the current time. `now()` is the transaction's start time, and a
    worker's clock can drift.
  - The improvement spec's `Complete` did not check expiry at all. Then whether a late worker or
    the reaper wins would depend on timing. With the check, the lease deadline is the one cutoff:
    after it, the job belongs to recovery.

- **Transitions are enforced by triggers.**
  - A CHECK constraint sees only one row version, so it cannot forbid `succeeded → queued`.
  - Application-only rules miss manual SQL, future tools, and bugs.
  - The triggers are `AFTER` triggers. `NOT NULL` and CHECK errors keep their precise names, and
    no other trigger can change the status after the check.
  - Violations use SQLSTATE 23514, like a CHECK constraint. The constraint name
    (`jobs_status_transition`) tells them apart, and the tests assert it.
  - Alternative: a table of allowed transitions referenced by a foreign key. That needs a
    `previous_status` column that every update must also set.
  - Cost: one PL/pgSQL call per inserted row and per status change. M12 will measure it.

- **Backoff is computed in Go with an injectable random number, not with SQL `random()`.**
  - The policy is a pure function, so unit tests check exact values and bounds.
  - The integration test fixes the draw and checks the persisted `next_run_at`.
  - The formula is full jitter: `random[0,1) × min(cap, base × 2^attempts)`. It spreads out jobs
    that failed together after a shared outage. Equal jitter would keep a minimum delay. Full
    jitter sometimes retries almost at once, which is the price for less bunching.

- **Error text is cleaned before storage.** Without this, a NUL byte or invalid UTF-8 in a handler
  error makes PostgreSQL reject the `Fail` transaction. The job then stays `running` until its
  lease expires, and the error is lost. Text is cut at a character boundary to fit the limits:
  4 KiB for the summary, enforced by a database constraint, and 128 bytes for the code.

- **Kept from earlier decisions.** The improvement spec's `run_at` and `completed_at` were mapped
  to the existing `next_run_at` and `finished_at`. The claim also skips a queued job at its
  attempt limit, a state only manual SQL can create.

**Failure modes handled**

| Situation | What happens | Shown by |
| --- | --- | --- |
| Many workers claim at once | Each job goes to one claimer; locked rows are skipped, not waited on | `TestConcurrentClaimersClaimEachJobOnce` |
| A job is not due yet, or a queued job is at its attempt limit | Not claimed | `TestClaimTakesOnlyDueJobsBelowTheirLimit` |
| A worker finishes after its lease expired | `ErrLeaseLost`; job and attempt unchanged | `TestFinalizationRequiresCurrentUnexpiredLease` |
| The stale earlier attempt of a retried job calls `Complete` | `ErrLeaseLost`; the new attempt is unaffected | `TestRetryableFailuresStopAtMaxAttempts` |
| `Complete` is called twice | The second call gets `ErrLeaseLost`; the first result stays | `TestCompleteRecordsResultOnce` |
| The database fails partway through finalization | Both rows roll back; the lease still works afterwards | `TestFinalizationFailureRollsBackBothRows` |
| A bug or manual SQL tries an illegal transition | Rejected with SQLSTATE 23514 | `TestIllegalTransitionsAreRejectedInSQL` |
| Handler error text has a NUL byte, invalid UTF-8, or is huge | Cleaned and cut; the failure is recorded | `TestFailureTextIsCleanedAndBounded` |
| Many jobs fail together | Retry times spread between now and the backoff ceiling | `TestBackoffDelay`, `TestRetryWaitsForPersistedBackoff` |

**Limits (later milestones).**
- An expired lease stays `running` until the M10 reaper closes it. Heartbeats are also M10.
- The connection can drop after the claim's statement is sent. Then the error hides whether the
  claim committed. The design handles this: the worker does not run the jobs, and lease expiry
  returns them. It can only be tested once the reaper exists.
- `cancelled` exists in the schema, but nothing cancels jobs yet (M11 CLI).
- The claim query's plan at scale and the triggers' cost are unmeasured (M12 and M13).

**Interview questions you should be able to answer**

1. *Why `FOR UPDATE SKIP LOCKED` in the claim, and what goes wrong without the row lock?*
   - Without a lock, two claimers read the same queued rows. The second claimer's `UPDATE` waits
     for the first to commit, then re-checks only its own `WHERE`, which is `j.id = picked.id`.
     The row still matches, so the second claimer takes a job that is already running. That is a
     double execution, and the injected-bug run showed it.
   - A plain `FOR UPDATE` is correct but makes claimers wait on each other. `SKIP LOCKED` skips
     rows other claimers hold. The cost is best-effort ordering instead of strict FIFO.
2. *Why does a lease token authorize `Complete` instead of the worker ID, and why is expiry checked
   in a separate statement after the lock?*
   - A worker can lose a lease and later claim the same job again. Its stale goroutine would still
     match a worker-ID check. A fresh token per claim cannot match.
   - PostgreSQL checks a locking statement's `WHERE` before waiting for the lock. It checks it again
     only if the blocker changed the row. Checking expiry with `clock_timestamp()` in a later
     statement, while the lock is held, makes the lease deadline exact.
3. *A handler succeeded, but `Complete` returned a network error. What state is the job in, and
   what should the worker do?*
   - Unknown: the commit may or may not have happened. Calling `Complete` again with the same lease
     is safe.
   - If the first call committed, the retry gets `ErrLeaseLost`. The attempt row, whose status is
     `succeeded` under this token, shows the first call won.
   - If it did not commit and the lease is still valid, the retry records the result.
   - If the lease has expired, recovery will run the job again. That is why handlers must be
     idempotent: QueueFlow is at-least-once, not exactly-once.

### Reproduce

```sh
git checkout 4cb14af
set -a; . ./.env; set +a
docker compose up -d --wait --wait-timeout 60
export QUEUEFLOW_TEST_DATABASE_URL="$DATABASE_URL"
go test -race -tags=integration -count=1 -timeout=2m -v ./tests/integration/...
```

---

## M08: Enqueue with idempotency (2026-12-08)

### Result

- `Store.Enqueue` durably adds a job and returns its ID once the insert has committed.
- `Store.EnqueueTx` adds a job inside the caller's transaction, so the job commits or rolls back
  with the business change that caused it.
- An optional idempotency key makes a submission safe to retry. A repeat with the same key and the
  same content returns the first job. The same key with different content returns
  `ErrIdempotencyConflict` and inserts nothing.
- Keys are unique within a queue.
- 16 concurrent identical submissions created exactly one job, and all 16 callers got its ID.

### Setup

Same machine, PostgreSQL 18.7 in Compose, and Go 1.27.4 as M07. Code at commit `3067ce7`, run
2026-12-08 04:00 UTC.

### Evidence

Every M07 command passed again at `3067ce7`, with the integration suite run both with and without
`-race`.
- `go test -v ./internal/...` reports 111 passing tests and subtests. The new ones cover canonical
  JSON, submission validation, and fingerprint equality.
- **Golden fingerprint.** It was computed outside Go from the documented format, with
  `printf ... | shasum -a 256` (the exact command is in
  [`submission_test.go`](../internal/jobs/submission_test.go)).
- **Integration tests.** The suite has 30 top-level tests, 6 of them new in
  [`enqueue_test.go`](../tests/integration/enqueue_test.go).
- **The tests catch real bugs.** Two bugs were injected by hand and removed:
  - Deleting `ON CONFLICT ... DO NOTHING` made the concurrency test fail with
    `duplicate key value violates unique constraint "jobs_queue_idempotency_key_idx"`.
  - Skipping the fingerprint comparison made all five conflict cases fail. A reused key with
    different content was then silently accepted.

### What changed and why

**Problem.**
- Producers need a way to add jobs that survives retries. A client whose request times out cannot
  tell whether the job was created. Retrying without a key can create a duplicate job.
- Producers that write business data also need the job to commit with that data. Otherwise a crash
  between the two writes loses the job or orphans it.

**What was added.**
- [`internal/store/enqueue.go`](../internal/store/enqueue.go): `Enqueue` and `EnqueueTx`.
- [`internal/jobs/submission.go`](../internal/jobs/submission.go): validation, defaults, and the
  fingerprint.
- [`internal/jobs/canonical.go`](../internal/jobs/canonical.go): canonical JSON.
- [`migrations/00003_queue_scoped_idempotency.sql`](../migrations/00003_queue_scoped_idempotency.sql):
  a per-queue unique index on the key, and a 128-byte bound on the kind.

**Decisions and alternatives.**

- **Keep the conflict check.** The improvement spec said a repeated key should always return the
  existing ID. That turns a client bug into silent data loss. Suppose a client reuses `order-42`
  for a different order: it gets back the first order's job and believes the second was queued.
  Comparing a fingerprint costs one hash and makes that bug loud.

- **Scope keys per queue.** Producers on different queues can choose keys without coordinating.
  The scope belongs in the unique index, not only in application code, so concurrent inserts are
  still decided by PostgreSQL.

- **`INSERT ... ON CONFLICT DO NOTHING`, then read the existing row.**
  - Alternative: check, then insert. Two callers can both see no row and both insert.
  - Alternative: insert and catch the unique-violation error (23505). That works in autocommit. But
    inside `EnqueueTx`, any SQL error aborts the caller's whole transaction, including their
    business writes.
  - With `DO NOTHING`, a concurrent insert of the same key makes PostgreSQL wait for the other
    transaction, then skip if it committed. The follow-up `SELECT` is a new statement, so under
    READ COMMITTED it sees that row.

- **What the fingerprint covers.**
  - It covers what the job will do: its kind, payload, priority, effective `max_attempts`, and an
    explicit `run_at`.
  - It leaves out an omitted `run_at`, because "now" differs on every retry.
  - It leaves out the queue and key, because they define the scope of the comparison.
  - The payload is hashed in canonical form, so reordered keys or added whitespace still count as
    a retry. Number spelling is kept: `1` and `1.0` conflict. Normalizing numbers would mean
    deciding whether `9007199254740993` equals `9007199254740992`, which float conversion gets
    wrong.
  - The payload itself is stored as submitted. The canonical form is used only for hashing.

- **Reject duplicate object keys.** In `{"a":1,"a":2}`, different parsers keep different values. The
  handler and the fingerprint could then disagree about what the job means.

- **A versioned format.** `fingerprint_version` is stored with each hash. A future format can then
  be introduced without misreading old rows as conflicts. A golden test, computed outside Go, pins
  version 1.

**Failure modes handled**

| Situation | What happens | Shown by |
| --- | --- | --- |
| A client retries after a timeout, possibly concurrently | One job; every caller gets its ID | `TestConcurrentIdenticalSubmissionsCreateOneJob` |
| A client reuses a key for different work | `ErrIdempotencyConflict`; the first job is unchanged | `TestIdempotencyKeyRules` |
| The same request is sent with reordered JSON keys | Treated as a retry | `TestIdempotencyKeyRules` |
| A crash between a business write and the enqueue | `EnqueueTx` puts both in one transaction; a rollback removes both | `TestEnqueueTxCommitsWithTheCallersTransaction` |
| A conflict in the middle of a caller's transaction | No SQL error; the caller can continue and commit | `TestEnqueueTxConflictKeepsTheCallersTransactionUsable` |
| Malformed, ambiguous, or oversized input | Rejected before any write | `TestNormalizeRejectsInvalidSubmissions`, `TestEnqueueRejectsInvalidSubmissionWithoutWriting` |

**Limits.**
- Keys never expire, because no retention policy exists yet.
- Under REPEATABLE READ or SERIALIZABLE, `EnqueueTx` can return a serialization failure when
  another transaction committed the same key. The caller retries its whole transaction, as
  PostgreSQL requires at those levels.

**Interview questions you should be able to answer**

1. *Two requests with the same idempotency key arrive at the same moment. Walk through what
   PostgreSQL does.*
   - Both run `INSERT ... ON CONFLICT DO NOTHING`. The first inserts the index entry.
   - The second finds the uncommitted entry and waits for the first transaction to finish.
   - If the first commits, the second inserts nothing and returns no row. It then reads the
     committed row and compares fingerprints.
   - If the first rolls back, the second's insert goes ahead. Exactly one job exists either way.
2. *Why not catch the unique-violation error and look the row up?*
   - In autocommit it works.
   - Inside the caller's transaction, any error aborts the transaction, so the caller's other
     writes are lost too. `DO NOTHING` reports the conflict as "no row returned", which leaves the
     transaction usable.
3. *Why does the fingerprint keep `1` and `1.0` distinct, and why are duplicate keys rejected?*
   - Treating them as equal means converting numbers. Floats cannot represent every JSON integer,
     so two different payloads could then compare equal.
   - Duplicate keys have no single meaning. The fingerprint and the handler might each read a
     different value.
   - Strictness here can only cause a visible conflict, never a silently wrong job.

---

## M09: HTTP submission and query API (2026-12-08)

### Result

- `cmd/api` serves `POST /v1/jobs`, `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/attempts`,
  `/healthz`, and `/readyz`.
- A submission gets `202` only after the job commits. A retry with the same `Idempotency-Key`
  gets `200` and the same job ID. A reused key with different content gets `409`.
- Every malformed or invalid request is rejected with a stable error code, and nothing is written.
- Reads never return lease tokens, fingerprints, or payloads.

### Setup

Same machine, PostgreSQL 18.7 in Compose, and Go 1.27.4 as M07. Code at commit `9558a6d`, run
2026-12-08 04:33 UTC.

### Evidence

- Every M07 command passed at `9558a6d`, with the integration suite run both with and without
  `-race`.
- `go test -v ./internal/... ./migrations/...` reports 133 passing tests and subtests. The new ones
  cover the job catalog, envelope decoding, and the migration version helper.
- The integration suite has 35 top-level tests, 5 of them new in
  [`api_test.go`](../tests/integration/api_test.go).
- **Commit before 202.** A failpoint trigger made the job insert fail. The response was `500`, no
  job existed, and the database error text did not appear in the response. A retry with the same
  key, after the failpoint was removed, got `202`.
- **Smoke test of the real binary.** It ran in a scratch schema that was then dropped.
  - `go build ./cmd/api`, then the scratch schema was migrated.
  - A submission got `202` with `Location`. The replay got `200` with the same job ID.
  - The job and attempts reads returned UTC timestamps, and `/readyz` returned `200`.
  - SIGTERM gave exit status 0 after the log line `shutting down`.

### What changed and why

**Problem.** The store can be used only from Go code in the same repository. A producer in another
language, or a person with `curl`, needs a network interface. Over HTTP it also needs a clear
answer to "did my job get accepted?" when a response can be lost.

**What was added.**
- [`internal/api`](../internal/api): handlers, and strict decoding in
  [`decode.go`](../internal/api/decode.go).
- [`cmd/api`](../cmd/api/main.go): the server process.
- [`internal/catalog`](../internal/catalog): the supported job kinds and their payload shapes.
- `Store.GetJob` and `Store.ListAttempts`: [`read.go`](../internal/store/read.go).
- `migrations.CheckCurrent`, which readiness uses.

**Decisions and alternatives.**

- **`202 Accepted`, sent only after the commit.** The job runs later, so `201 Created` with a result
  would promise too much. Sending `202` before the commit would mean a crash could lose a job the
  client believes was accepted. When the database fails, the response is a `500` that says the
  outcome is unknown and asks for a retry with the same key. That is the honest answer when a
  commit's result is ambiguous, and it is safe because of M08's idempotency.

- **The shape of the body is checked before its meaning.**
  - `400` means the request is malformed: invalid JSON, duplicate or unknown fields, a `null`, or a
    wrong type.
  - `422` means it is well formed but unacceptable: an unknown kind, an out-of-range option, or a
    payload that doesn't match its kind.
  - A client can then tell "my code builds requests wrong" from "this value is not allowed".
  - Explicit `null` is rejected rather than defaulted. `"max_attempts": null` is likely a bug in
    the client, and guessing would hide it.

- **A shared job catalog.** The API accepts a job only if its kind is registered and its payload
  has the expected shape. Otherwise a bad payload would be accepted, then fail on a worker as a
  permanent error. Rejecting it at the door gives the client an immediate `422`. The workers in M10
  use the same catalog, so the API and the workers cannot disagree about which kinds exist.

- **`/healthz` versus `/readyz`.**
  - Liveness does not touch the database. If it did, a PostgreSQL outage would make the
    orchestrator restart every API process, which fixes nothing and adds load.
  - Readiness checks PostgreSQL and the schema version, so an instance is taken out of rotation
    while it cannot do useful work.
  - The schema check accepts a database that is newer than the binary, so a rolling deploy can
    migrate first.

- **Lease tokens are never exposed.** A token is the authority to finish an attempt. Returning it
  from a read endpoint would let any reader complete or fail someone else's job.

- **The standard library only.** Go 1.22's `ServeMux` route patterns (`GET /v1/jobs/{id}`), `mime`,
  `http.MaxBytesReader`, and `log/slog` cover the needs. No router or framework dependency was
  added.

**Failure modes handled**

| Situation | What happens | Shown by |
| --- | --- | --- |
| The database fails during a submission | `500` "outcome unknown, retry with the same key"; no job | `TestSubmitAcceptsOnlyAfterCommit` |
| The client never receives the `202` | A retry with the same key returns `200` and the same ID | `TestSubmitRetryAfterLostResponse` |
| A malformed, oversized, or ambiguous body | `400`, `413`, or `415`, with nothing written | `TestSubmitRejectsInvalidRequestsWithoutWriting` |
| An unknown kind or a bad payload shape | `422` before any write | the same test |
| A database outage | `/readyz` returns `503` while `/healthz` stays `200` | `TestHealthAndReadiness` |
| A binary newer than the schema | `/readyz` returns `503` until migrations run | `TestHealthAndReadiness` |

**Limits.**
- No authentication, TLS, or rate limiting yet. The server listens on loopback by default, and the
  spec lists these as required before any exposure.
- Unknown routes, and wrong methods on known routes, get Go's plain-text `404` and `405` rather
  than the JSON error shape.

**Interview questions you should be able to answer**

1. *Why return `202` rather than `201`, and why only after the commit?*
   - `202` says "accepted for processing" without promising a result. The job runs later.
   - Responding before the commit would let a crash lose a job the client was told about.
   - Responding after it means every `202` is durable. A lost `202` is handled by retrying with the
     same idempotency key.
2. *Your API returned `500` for a submission. Does the job exist?*
   - Maybe. The commit may have succeeded before the failure.
   - The client must retry with the same `Idempotency-Key`. If the job exists, the retry returns
     `200` with its ID. Otherwise the retry creates it.
   - That is why the error message says to retry with the same key, not a new one.
3. *Why doesn't `/healthz` check the database?*
   - Liveness answers "should this process be restarted?" A database outage is not fixed by
     restarting the API, and a restart storm adds load just as the database recovers.
   - Readiness answers "should this instance get traffic?" That one checks PostgreSQL and the
     schema version.

---

## M10: Workers, leases, heartbeats, and crash recovery (2026-12-08)

### Result

- `cmd/worker` claims due jobs from one queue and runs the catalog's handlers, several at a time.
  Jobs submitted through the API now run to `succeeded` or `dead`.
- Heartbeats keep a long job's lease alive. A worker that cannot renew its lease stops the
  handler before the lease can have expired.
- Every worker recovers expired leases. A worker killed with `kill -9` mid-job had its job
  finished by another worker 1.051 s after the kill, with a 1 s lease.
- On SIGTERM a worker stops claiming and lets running jobs finish. After the drain timeout it
  cancels the rest and puts their jobs back in the queue, due at once.
- A panicking handler fails its attempt instead of crashing the worker.
- A new job wakes idle workers through `LISTEN/NOTIFY`. Polling still covers anything a
  notification misses.

### Setup

Same machine, PostgreSQL 18.7 in Compose, Go 1.27.4, and Docker Engine 29.8.0 as M07. Code at
commit `5827431`, run 2026-12-08 05:50 UTC on a clean tree.

### Evidence

- Every M07 command passed at `5827431`, with the integration suite run both with and without
  `-race`.
- `go test -v ./...` reports 145 passing unit tests and subtests. The new ones cover the handlers
  of the built-in kinds, `jobs.Permanent`, and the worker's config rules.
- The integration suite has 53 top-level tests, 18 of them new:
  - 5 in [`lease_test.go`](../tests/integration/lease_test.go), for the store operations;
  - 10 in [`worker_test.go`](../tests/integration/worker_test.go), which run the real worker loop
    in the test process;
  - 3 in [`process_test.go`](../tests/integration/process_test.go), which build and run the
    `cmd/worker` binary.
- **Crash recovery with a real process.** `TestKilledWorkerProcessJobIsRecovered` started the
  binary with a 1 s lease and waited for it to start a 60-second job.
  - It sent SIGKILL, then checked that the job was still `running` under the dead worker's lease.
  - A second worker, polling for expired leases every 50 ms, finished the job 1.051 s after the
    kill.
  - The first attempt ended as `lease_expired` and the second as `succeeded`.
  - This is one run of a test, not a benchmark. M12 measures recovery time under load.
- **Notification wake-up.** In `TestWorkerWakesOnNotification` the worker polls only once a
  minute, so only a notification can start a job quickly. A job went from enqueue to `succeeded`
  in 13.6 ms (one run).
- **Stability.** Before the commit, the worker and process tests passed 3 consecutive `-race` runs.
  The commit was then amended to change one comment and drop a fixed sleep from the notification
  test. That test then passed 5 consecutive `-race` runs.
- **The tests catch real bugs.** Each bug below was injected alone into the committed code, and
  the named test was run against it. All 8 tests failed, and every file was restored.

  | Injected bug | Failing test |
  | --- | --- |
  | Heartbeats disabled | `TestWorkerHeartbeatKeepsALongJob` |
  | Heartbeat extends an expired lease | `TestHeartbeatExtendsOnlyACurrentLease` |
  | Recovery without `SKIP LOCKED` | `TestRecoverExpiredHonorsBatchAndSkipsLockedJobs` (lock timeout) |
  | Recovery never marks a job `dead` | `TestRecoverExpiredRequeuesThenKills` (the `jobs_finished_check` constraint also rejected it) |
  | Notifications received but ignored | `TestWorkerWakesOnNotification` |
  | Shutdown cancels handlers without draining | `TestWorkerDrainsRunningJobsAndClaimsNoMore` |
  | No local lease deadline | `TestWorkerStopsAHandlerWhenHeartbeatsCannotGetThrough` |
  | Shutdown records a normal failure instead of releasing | `TestWorkerReleasesJobsAfterTheDrainTimeout` |

- **Hosted CI.** After the push to `main`,
  [GitHub Actions run 48000145935](https://github.com/AnthonyChanng/queueflow/actions/runs/48000145935)
  passed at `b065631` on 2026-12-08 06:12 UTC. Both jobs passed: the Go checks, and the PostgreSQL
  integration tests with the race detector. `b065631` differs from `5827431` only in documentation
  files. This was the first hosted run of the M07–M10 code.
- **End-to-end smoke test of both binaries.** It ran in a scratch schema that was then dropped.
  - `cmd/api` and `cmd/worker` ran with their defaults: notifications on and a 1 s poll.
  - A `numbers.aggregate` job submitted with `curl` reached `succeeded` with the right result. Its
    row's `created_at` and `finished_at` are 14.8 ms apart (one sample).
  - A `demo.flaky` job failed twice, waited out its backoff, and succeeded on attempt 3.
  - SIGTERM gave exit status 0 for both processes.

### What changed and why

**Problem.** M07 to M09 can accept, claim, and finalize jobs, but nothing runs them. A worker has
to answer the questions a single SQL statement cannot:
- What if the handler outlives its lease?
- What if the process dies mid-job, or is asked to stop?
- What if a handler panics?
- How does an idle worker learn about new work without polling the database hard?

**What was added.**
- [`internal/jobs/handler.go`](../internal/jobs/handler.go): the handler contract. A handler
  gets a context and the job, and returns a JSON result or an error. `jobs.Permanent` marks an
  error not worth retrying.
- Handlers for the three catalog kinds, in [`kinds.go`](../internal/catalog/kinds.go).
- [`internal/store/lease.go`](../internal/store/lease.go):
  - `Heartbeat`, `Release`, and `RecoverExpired`;
  - a `Listener` for notifications.
- `store.WithNotify` and `store.OpenSized`.
- [`internal/worker`](../internal/worker): the claim loop, handler execution, heartbeats, lease
  recovery, the listener, and shutdown.
- [`cmd/worker`](../cmd/worker/main.go), configured from environment variables.

**Decisions and alternatives.**

- **Heartbeats lock the row before checking expiry, as finalization does.** A heartbeat runs every
  lease/3, so two can fail before the lease is in danger. It extends the lease only if the token
  matches and the lease has not expired. A single `UPDATE ... WHERE lease_expires_at > now` would
  evaluate expiry before waiting for a row lock, so it could revive a lease that expired during
  the wait (the same reasoning as M07's finalization). The rule is simple to state: an expired
  lease is never extended. Once expired, it belongs to recovery.

- **A local deadline, not only the database's answer.** If heartbeats cannot get through (the
  database is unreachable, or the row is locked), the worker cannot learn whether it still owns
  the job. It keeps a deadline of one lease after it *sent* the last successful heartbeat, or the
  claim. The database set the expiry when the statement ran, which was later, so the local
  deadline never ends after the real one. When it passes, the handler's context is cancelled.
  This assumes the two clocks run at about the same rate. It does not need them to agree on the
  time.

- **What a worker does after losing its lease.** The handler's context is cancelled. If the
  handler then fails, the worker records nothing, because the attempt is no longer its own.
  Recovery records it as `lease_expired`. If the handler succeeded anyway, the worker still calls
  `Complete`. The store accepts the result only if the lease really still holds. This matters for
  the local deadline, which is deliberately early.

- **Every worker recovers expired leases. There is no elected reaper.** The plan had one reaper
  at a time under `pg_try_advisory_lock`. `FOR UPDATE SKIP LOCKED` in the recovery statement
  already makes concurrent recoverers safe. Each takes different rows, and none waits for a job
  being heartbeated or finalized. Leader election would add a failure mode, a dead leader, and
  save only empty index scans.
  - The cost: every 5 s by default, each worker runs one query on the partial index of running
    leases.
  - A separate reaper process was rejected for the same reason: one more thing to deploy and keep
    alive.
  - Letting `Claim` take expired `running` rows directly was rejected in M07. The stale attempt
    would never be closed.

- **Recovery requeues at once, with no backoff.** A lease expiry usually means a crash, and a
  crash is detected only once the lease expires. A job that crashes its worker every time is
  therefore retried at most once per lease duration. `max_attempts` ends it, as `dead`, after its
  last lease expires.

- **Shutdown drains, then cancels and releases.**
  - Stopping the claim loop comes first, so no job is claimed after shutdown begins. A claim
    already sent is not interrupted. If it were cut off after PostgreSQL ran it, its jobs would be
    stuck until their leases expired.
  - Running handlers get the drain timeout (default 10 s) to finish normally.
  - Handlers still running are then cancelled, and their jobs are released: queued and due at
    once, with the attempt recorded as `worker_shutdown`.
  - A released attempt still counts toward `max_attempts`. Attempt rows are keyed by attempt
    number, so an uncounted attempt would have to reuse a number. And a job that is always
    running at shutdown could then retry forever.
  - A handler that ignores cancellation is reported in `Run`'s error. Its heartbeat stops, so its
    lease expires and another worker recovers the job.

- **Panics are retryable failures.** Go's default is to crash the process, which would end every
  other handler on that worker and wait a lease for recovery. A recovered panic is recorded with
  code `panic`, and the stack goes to the log, not the database. It counts as retryable because a
  panic can come from a transient state, and `max_attempts` bounds the cost if it does not.

- **An unknown kind is a permanent failure.** The API accepts only cataloged kinds, so an unknown
  kind means the API runs a newer catalog than the worker. Retrying on the same old worker cannot
  help. The operational rule is to deploy workers before the API that accepts a new kind.

- **`NOTIFY` in the insert's own statement.** With `store.WithNotify`, the insert runs as
  `WITH inserted AS (INSERT ...) SELECT id, pg_notify(...) FROM inserted`.
  - PostgreSQL delivers a notification only when its transaction commits. A rolled-back
    `EnqueueTx` or an idempotent replay therefore notifies nobody, and the test checks both.
  - A separate `NOTIFY` after the insert would cost a second round trip.
  - A trigger would notify on every insert, whatever the caller wanted.
  - Each worker runs `LISTEN` before its first claim. A job committed after that claim's snapshot
    therefore always reaches it.
  - Polling stays. A notification is lost while the listening connection reconnects, and retries
    that become due are not notified at all.
  - The switch exists so M12 can compare notify on and off. PostgreSQL serializes notifying
    transactions at commit, which may limit enqueue throughput.

- **Concurrency is bounded by slots, and claims match free slots.** The claim loop holds one token
  per running handler and claims only as many jobs as it has free slots, up to the batch size. It
  never holds a job it cannot start. A job waiting in a worker's memory would use up its lease
  without running. When a claim comes back full, the loop claims again as soon as a slot frees.
  When it comes back short, the queue has nothing more due, and the loop waits for a notification
  or the poll.

**Failure modes handled**

| Situation | What happens | Shown by |
| --- | --- | --- |
| A worker process is killed mid-job | Its lease expires. Another worker's recovery closes the attempt as `lease_expired` and the job runs again | `TestKilledWorkerProcessJobIsRecovered` |
| A handler runs longer than its lease | Heartbeats keep it. A 2 s job with a 400 ms lease, and recovery every 50 ms, needed 1 attempt | `TestWorkerHeartbeatKeepsALongJob` |
| A worker stalls past its lease | Its next heartbeat gets `ErrLeaseLost` and cancels the handler. The job's next attempt succeeds | `TestWorkerCancelsAHandlerThatLostItsLease` |
| Heartbeats cannot reach the database | The local deadline cancels the handler at most one lease after its last successful heartbeat | `TestWorkerStopsAHandlerWhenHeartbeatsCannotGetThrough` |
| A lease expires on the last attempt | The job becomes `dead` | `TestRecoverExpiredRequeuesThenKills` |
| A stale worker finishes after recovery | `ErrLeaseLost`, nothing changes | the same test, and `TestWorkerReportsAHandlerThatIgnoresCancellation` |
| Recovery meets a job being heartbeated or finalized | It skips the job, and a later pass takes it if the lease is still expired | `TestRecoverExpiredHonorsBatchAndSkipsLockedJobs` |
| SIGTERM with jobs running | They finish, and nothing new is claimed | `TestWorkerDrainsRunningJobsAndClaimsNoMore`, `TestWorkerProcessDrainsOnSIGTERM` |
| Jobs outlast the drain timeout | They are cancelled and released, due at once | `TestWorkerReleasesJobsAfterTheDrainTimeout` |
| A handler ignores cancellation | `Run` reports it, and the job's lease runs out for recovery | `TestWorkerReportsAHandlerThatIgnoresCancellation` |
| A handler panics, returns invalid JSON, or has an unknown kind | Retryable `panic`; permanent `invalid_result`; permanent `unsupported_kind` | `TestWorkerRecordsPanicsUnknownKindsAndInvalidResults` |
| Several workers on one queue | 300 jobs over 3 workers ran once each, with 300 attempt rows | `TestWorkersShareAQueueWithoutDuplicates` |
| The schema is older than the worker | The worker refuses to start | `TestWorkerProcessRequiresCurrentSchema` |

**Limits.**
- Retries, recoveries, and releases send no notification. Idle workers find them at their next
  poll, 1 s by default.
- Notification channels are per database, not per schema, so separate schemas in one database
  wake each other's workers. That costs an empty claim, never a wrong one.
- Recovery takes up to one lease plus one recovery interval: 35 s with the defaults.
- Go cannot stop a goroutine. A handler that ignores cancellation keeps running until the process
  exits, even after its job has moved on.
- One worker process serves one queue.
- When every slot is busy, each freed slot triggers its own claim of one job. Whether batching
  across slots would help is a question for M12's measurements.
- Logs are the only telemetry so far. Metrics are M11.

**Interview questions you should be able to answer**

1. *A worker pauses for longer than its lease, then wakes and tries to record success. What
   happens, and what can still go wrong?*
   - Recovery has already closed the attempt and requeued the job, so `Complete` finds a different
     token or state under the row lock. It gets `ErrLeaseLost`, and nothing changes.
   - Its local deadline would normally have cancelled the handler first.
   - Neither can undo side effects the handler already caused, so the job may run twice. That is
     the at-least-once contract, and handlers deduplicate external effects with the job ID.
2. *Why does every worker run lease recovery instead of one elected reaper?*
   - `SKIP LOCKED` lets several recoverers work at once without waiting for or repeating each
     other. Each locks different expired rows and skips rows another transaction holds.
   - Electing a leader adds a failure mode, the leader dying, and saves only cheap indexed queries
     on a partial index.
   - The cost to watch is N workers × one query per interval, which M12 can measure.
3. *Why is the notification sent in the same statement as the insert, and why do workers still
   poll?*
   - `pg_notify` is transactional: PostgreSQL delivers it only after the insert commits. Workers
     never wake for a job they cannot see, and a rolled-back or replayed submission sends nothing.
   - Workers `LISTEN` before their first claim, so a commit after that claim is never missed while
     the connection is up.
   - Notifications are still only a hint. They are lost while a connection reconnects, and retries
     that become due are never notified. Polling is the guarantee.
