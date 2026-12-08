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

---

## M11: Observability and CLI (2026-12-08)

### Result

- Workers and the API serve Prometheus metrics at `/metrics`: attempts by outcome, how long jobs
  waited to start, handler duration, claim batch size, recovered leases, and queue depth by state.
- A worker with the three built-in kinds serves 113 series. The set was the same before and after
  jobs ran, including a job of a kind the worker does not know.
- Logs are JSON lines. One `demo.flaky` job that failed twice and then succeeded was found in the
  logs by its ID: 4 lines, whose attempt numbers and worker ID matched its 3 stored attempts.
- The `queueflow` command adds, counts, inspects, cancels, and retries jobs, and applies
  migrations.
- `cancel` and a competing claim never both win. `retry` adds a new job that copies a dead or
  cancelled one, and 16 retries of one job at the same moment created one copy.
- No performance number is reported here. M12 measures throughput and latency.

### Setup

Same machine, PostgreSQL 18.7 in Compose, Go 1.27.4, and Docker Engine 29.8.0 as M07 (Apple M2,
8 cores, macOS 27.0). The final checks ran on 2026-12-08 at 23:08 UTC, on the tree that the M11
commit records. The laptop was on battery with its lid closed all evening, which matters for one
finding under Evidence.

### Evidence

- Every baseline command passed: `gofmt -l .`, `go vet ./...`, `go vet -tags=integration ./...`,
  `go build ./...`, `go test ./...`, and `go test -race ./...`.
- `go test -race -v ./...` reports 207 passing unit tests and subtests (145 at M10). The new ones
  cover the metrics format, the logger, the worker's label rules, and the command line's
  argument checks.
- The integration suite has 75 top-level tests, 22 of them new, and passed with and without
  `-race`:
  - 9 in [`admin_test.go`](../tests/integration/admin_test.go), for `Stats`, `Cancel`, `Retry`,
    and the wait time a claim reports;
  - 6 in [`observability_test.go`](../tests/integration/observability_test.go), for logs,
    metrics, and the API's `retry_of` and `retried_as` fields;
  - 7 in [`cli_test.go`](../tests/integration/cli_test.go), for the `queueflow` commands.
- **One job, traced.** `TestAJobCanBeFollowedThroughLogsAttemptsAndMetrics` runs the API and a
  worker in the test process, both logging to one buffer.
  - A `demo.flaky` job with `fail_times` 2 was submitted over HTTP.
  - 4 log lines carried its ID: `job enqueued` from the API, then `attempt failed` for attempts 1
    and 2, then `job succeeded` for attempt 3.
  - Each worker line's attempt number, worker ID, and error text matched the attempt row with the
    same number.
  - The counters read 2 `retried` and 1 `succeeded` for `demo.flaky`.
- **Bounded labels.** The same test also ran a `numbers.aggregate` job and a job of kind
  `mystery.kind`, which the worker's catalog lacks. The set of series was read before any job and
  again after all 5 attempts. Both sets had 113 series, and the unknown kind was counted under
  `kind="other"`. No job ID, worker ID, kind name, or error text from those jobs appeared anywhere
  on the page.
- **The format is checked by Prometheus's own parser.** The tests parse every page with
  `expfmt.TextParser` from `prometheus/common` and compare values. `go list -deps ./cmd/...`
  lists no Prometheus package, so no command links that code.
- **Cancel against claim.** `TestCancelAndClaimNeverBothWin` enqueues 300 jobs, then runs 4
  claimers from the front of the queue and 4 cancellers from the back. In one run 237 jobs were
  claimed and 63 cancelled. The split varies by run. The sum is always 300, no job is in both
  sets, and every cancelled job has zero attempts.
- **The real binaries.** A smoke test ran `cmd/api`, `cmd/worker`, and `cmd/queueflow` against a
  scratch schema that was then dropped.
  - `queueflow enqueue` added a `demo.flaky` job. `queueflow inspect` showed 3 attempts, the last
    one `succeeded`. The README shows that output.
  - A job that died was retried with `queueflow retry`. A second `retry` printed the same new ID.
  - `queueflow cancel` on an already cancelled job exited with status 1.
  - The worker's page had 113 series on 123 lines. For `demo.flaky` it read 2 `retried`,
    1 `succeeded`, and 2 `dead`. The wait histogram had 6 observations, and the batch histogram
    counted 6 jobs over 12 claims.
- **The tests catch real bugs.** Each bug below was injected alone, and the named test was run
  against it. All 14 tests failed, and every file was restored.

  | Injected bug | Failing test |
  | --- | --- |
  | The raw kind is used as a label | `TestAJobCanBeFollowedThroughLogsAttemptsAndMetrics` (series changed) |
  | A retried attempt is not counted | the same test |
  | A success is logged only at debug level | the same test (3 lines, not 4) |
  | The API serves a queue depth cached at startup | `TestAPIMetricsReportQueueDepthFromPostgreSQL` |
  | A failing collector still returns `200` | `TestHandlerFailsTheWholeScrapeWhenACollectorFails` |
  | Histogram bounds are exclusive | `TestHistogramBucketsAreCumulativeAndInclusive` |
  | Label values are not escaped | `TestLabelValuesAndHelpAreEscaped` |
  | Wait time is measured from creation, not from the due time | `TestClaimReportsHowLongTheJobWaited` |
  | `Stats` counts scheduled jobs as due | `TestStatsCountsJobsByQueueAndState` |
  | `Cancel` reads the status without locking the row | `TestCancelAndClaimNeverBothWin` (a constraint also rejected the write) |
  | Concurrent retries are not reconciled | `TestConcurrentRetriesCreateOneCopy` (unique index violation) |
  | `Retry` copies the idempotency key | `TestRetryRunsADeadJobAgainAsALinkedCopy` (unique index violation) |
  | `Retry` accepts a succeeded job | `TestRetryAcceptsOnlyDeadAndCancelledJobs` |
  | `queueflow enqueue` sends no notification | `TestCLIEnqueueWakesAListeningWorker` |

  The `Retry` bug needed two edits. `Retry` refuses a wrong status both in its SQL and in Go, and
  with only one of them removed the test still passed, because the other still refused.

- **A finding about clocks.** During verification, `TestWorkerHeartbeatKeepsALongJob` (an M10
  test) failed in one full `-race` run: the job took 2 attempts, not 1.
  - It was not caused by M11. Run alone 12 times, it failed once at the M10 commit `d1a6546` and
    once with the M11 changes, with `-race` and without: 4 failures in 48 runs.
  - The failing run's log shows no failed heartbeat. The lease simply expired.
  - The cause was the laptop. With its lid closed, on battery, macOS put it to sleep every few
    minutes (`pmset -g log` shows the `Maintenance Sleep` entries). After a sleep, the database
    container's clock is behind, and it is then stepped forward.
  - A 60-second measurement compared PostgreSQL's `clock_timestamp()` with the test process's
    steady clock. PostgreSQL's clock was stepped forward twice: by 2.255 s, and by 9 min 19.9 s.
  - Leases are measured on PostgreSQL's wall clock, so a forward step expires them early. The
    worker then behaved as designed: recovery requeued the job, the heartbeat reported the lease
    lost, and the second attempt succeeded.
  - Two later full runs of every suite passed. The laptop slept 6 times during the first and
    not at all during the second, at 23:08 UTC, which is the run the numbers above come from.
  - This limit is now in the [spec](PROJECT_SPEC.md#7-reliability-contract-and-limits), and the
    README says to run the integration tests on a machine that stays awake.

### What changed and why

**Problem.** After M10 the queue ran jobs, but the only way to see what it was doing was to read
text logs and query the tables by hand. An operator needs answers to four questions:
- Are workers keeping up, or is work piling up?
- How often do attempts fail, and how do they end?
- What happened to this one job?
- How do I stop a job that should not run, or run a failed one again?

**What was added.**
- [`internal/metrics`](../internal/metrics/metrics.go): counters, histograms, and gauges read at
  scrape time, written in the Prometheus text format.
- [`internal/worker/metrics.go`](../internal/worker/metrics.go): what a worker counts.
  [`internal/api/metrics.go`](../internal/api/metrics.go): queue depth.
- [`internal/logging`](../internal/logging/logging.go): one JSON logger for every command, with
  `QUEUEFLOW_LOG_LEVEL`.
- [`internal/store/admin.go`](../internal/store/admin.go): `Stats`, `Cancel`, and `Retry`.
- [Migration 00004](../migrations/00004_retry_lineage.sql): the `retry_of` column and its unique
  index.
- [`internal/cli`](../internal/cli/cli.go) and [`cmd/queueflow`](../cmd/queueflow/main.go): the
  command.
- `Claim` now returns how long each job waited, and `GET /v1/jobs/{id}` returns `retry_of` and
  `retried_as`.

**Decisions and alternatives.**

- **The metrics format is written by hand, with no `client_golang`.** The project's rule is to
  add a dependency only for a current need. QueueFlow needs counters, histograms, and gauges in
  one text format, which is about 400 lines.
  - `client_golang` would add its own dependencies to every binary, and features this project
    does not use: process and Go runtime collectors, protobuf output, summaries, exemplars.
  - The risk of writing a format by hand is getting it subtly wrong. So the tests do not only
    compare text. They parse the output with Prometheus's own parser and compare the values. That
    parser is imported only by tests.
  - What is lost: the standard `go_` and `process_` metrics, and OpenMetrics output.

- **Every label takes its values from a fixed set.** A time series exists for each combination of
  label values, and a metrics server keeps every series in memory. A label holding a job ID would
  create a series per job.
  - The worker's labels are its one queue, the catalog's kinds, six outcomes, and two recovery
    results.
  - A kind comes from a stored job, so it is not trusted as a label. A kind the catalog lacks is
    counted as `other`.
  - Job IDs, worker IDs, and error text go to logs, where each line is paid for once.

- **Every worker series is created at zero at startup.** A counter that first appears with its
  first event has no earlier zero, so a rate over it misses that first event, and an alert on it
  cannot tell "no failures" from "no data". It also makes the bounded-labels claim testable: the
  set of series must be identical before and after any workload.

- **Workers report their own work, and the API reports queue depth.** Counters and histograms
  describe what one process did, so each worker serves its own, and Prometheus adds them up.
  Queue depth describes the database. If every worker reported it, the same number would be
  scraped once per worker.
  - The API reads it from PostgreSQL at each scrape. A cached value would be wrong whenever the
    cache was older than the scrape, and a scrape happens only every few seconds.
  - The cost is one `GROUP BY` over `jobs` per scrape. See Limits.

- **A failing collector fails the whole scrape.** If the API cannot read PostgreSQL, `/metrics`
  returns `500`. Serving the page without the queue depth would look like an empty queue, and
  Prometheus would record nothing as wrong. A failed scrape sets `up` to 0, which is alertable.

- **A worker serves metrics only when given an address.** Several workers often share a host, and
  they cannot share a default port. A worker with no address set serves nothing. A busy or
  invalid address stops the worker at startup, before it claims a job.

- **Wait time is measured by PostgreSQL, in the claim statement.** It is the database's clock
  minus the job's `next_run_at`, in the statement that claims the job. Both times come from one
  clock, so a worker whose clock is wrong cannot distort it.
  - It counts from when the job became due, not from when it was created. A job scheduled for
    tomorrow has not been waiting on workers for a day.
  - Measuring in the worker, as "now minus `created_at`", was rejected for both reasons.

- **A finished attempt is logged at info level.** M10 logged a success at debug level, so at the
  default level a job that succeeded left no line. The exit check asks for a job that can be
  traced, so every finished attempt now leaves one line. The cost is one line per attempt, and
  `QUEUEFLOW_LOG_LEVEL=warn` turns it off.

- **Retry adds a new job. It does not reopen the old one.** Since M07 the rule has been that
  `succeeded`, `dead`, and `cancelled` never change, and a database trigger enforces it.
  - Reopening a dead job would mean relaxing that trigger, and deciding what to do with its
    attempt count, which has reached `max_attempts`. Resetting the count would break the rule
    that attempt numbers are unique per job. Raising the limit would let a job exceed the
    documented maximum of 10.
  - A copy keeps the failed job and its attempts as a record, starts a clean attempt count, and
    needs no new state transition. `retry_of` links the two, and the API and CLI show the link
    from both ends.
  - The copy does not take the idempotency key. Keys are unique per queue, and the source job
    still owns its key, so a client that resubmits still gets the source job.

- **One retry per job, enforced by a unique index.** Two operators who retry the same dead job
  want one new job, not two. `INSERT ... ON CONFLICT (retry_of) DO NOTHING` lets the database
  resolve it, as M08 does for idempotency keys. The loser is given the winner's copy. A
  check-then-insert query would let both pass the check.

- **Cancel locks the row, then changes it only if it is still queued.** A claim takes the same
  row lock, with `SKIP LOCKED`. Whichever gets the lock first wins. A cancel that comes second
  sees `running` and is refused. A claim that comes second skips the locked row and, after the
  cancel commits, no longer finds it queued.
  - Cancelling a running job is not supported. It would need the worker to notice and stop the
    handler, which the spec lists as out of scope.

- **The CLI talks to PostgreSQL, not to the HTTP API.** An operator's tool must work when the API
  is down, and `migrate` has to work before the API can start at all. It calls the same store
  operations as the API, and `enqueue` applies the same validation, including the catalog.
  - Cancel and retry are not in the HTTP API. It has no authentication, and both act on other
    clients' jobs.
  - Results go to standard output and everything else to standard error. Exit status 2 means the
    command line was wrong and nothing was attempted, so a script can tell a typo from a failure.

**Failure modes handled**

| Situation | What happens | Shown by |
| --- | --- | --- |
| A job has a kind the worker does not know | It is counted under `kind="other"`. No series is added | `TestAJobCanBeFollowedThroughLogsAttemptsAndMetrics`, `TestKindLabelIsLimitedToTheCatalog` |
| The API cannot read PostgreSQL during a scrape | `500`, with no partial page | `TestAPIMetricsReportQueueDepthFromPostgreSQL` |
| A label value holds a quote, a backslash, or a newline | It is escaped, and Prometheus's parser reads the original back | `TestLabelValuesAndHelpAreEscaped` |
| The metrics address is busy, or the log level is unknown | The worker exits at startup, names the setting, and claims nothing | `TestWorkerProcessRejectsBadObservabilitySettings` |
| A worker's job is taken back after its lease expires | Counted as a recovered lease, not as an attempt the worker finished | `TestWorkerCountsRecoveredLeases` |
| A cancel and a claim race for one job | Exactly one wins, and the other is told | `TestCancelAndClaimNeverBothWin` |
| Cancel of a running or finished job | Refused, nothing changes, and the running job's worker can still finish it | `TestCancelRefusesAJobThatIsNotQueued` |
| Two retries of one job at once | One copy; every caller gets its ID | `TestConcurrentRetriesCreateOneCopy` |
| Retry of a job that has an idempotency key | The copy has no key, and the source still answers for it | `TestRetryRunsADeadJobAgainAsALinkedCopy` |
| Retry of a job that is queued, running, or succeeded | Refused, and no job is added | `TestRetryAcceptsOnlyDeadAndCancelledJobs` |
| The command runs against an older schema | Refused, with the command to run | `TestCLIMigrateBringsASchemaUpToDate` |
| A wrong command line | Exit status 2 before any connection is made | `TestUsageErrorsExitTwoBeforeConnecting` |
| `queueflow enqueue` repeated with the same key | The first job's ID, and nothing is added | `TestCLIEnqueueAddsTheJobItDescribes` |

**Limits.**
- `Stats` and the queue depth metric count every row of `jobs` on each call. There is no
  retention yet, so the table only grows. M12 can measure the cost, and M13's retention job
  bounds it.
- Queue depth has five series per queue. A job's queue name is chosen by whoever submits it, so
  a client that invents queue names adds series. Workers are not affected: each serves one queue.
- Counters live in a worker's memory and restart at zero with it, which Prometheus expects.
  Recovered leases are counted by whichever worker recovered them.
- The API has no metrics for its own requests. Its request log has them.
- Histogram buckets are fixed, from 1 ms to 300 s. A longer handler lands in the last bucket.
- A retry's wait time counts from the end of its backoff, not from the failure.
- `-delay` cannot be combined with `-key`, and `retry` cannot change the payload.
- Anyone with the database's credentials can run every `queueflow` command.
- Leases follow PostgreSQL's wall clock. A forward step expires them early, as found above.
- Hosted CI has not run this commit yet. It runs on the next push.

**Interview questions you should be able to answer**

1. *Why is there no job ID label on your metrics, and what about the kind label?*
   - Each distinct combination of label values is its own time series, kept in memory by the
     metrics server. A job ID label would create one series per job, without limit.
   - Labels answer aggregate questions, such as the failure rate per kind. Logs answer questions
     about one job, and the job ID is in every log line.
   - A kind is read from a stored job, so it is only used as a label if the worker's catalog has
     it. Anything else is counted as `other`. A test compares the set of series before and after
     jobs run: 113 both times.
2. *Why does `retry` create a new job instead of moving the dead job back to `queued`?*
   - Finished jobs are final, and a database trigger enforces that. Reopening one needs a new
     transition, and a decision about an attempt count that has already reached its limit.
   - A copy keeps the failed job's attempts as a record and starts a clean count. `retry_of`
     links them.
   - A unique index on `retry_of` makes concurrent retries produce one copy, and the copy leaves
     the idempotency key with the original, so resubmitting with that key still finds it.
3. *A cancel and a worker's claim reach the same queued job at the same moment. What happens?*
   - Both need the job's row lock. The claim uses `FOR UPDATE SKIP LOCKED`, and the cancel uses
     `FOR UPDATE` and then updates only if the status is still `queued`.
   - If the cancel locks first, the claim skips the row. After the cancel commits, the job is
     `cancelled` and no claim matches it.
   - If the claim locks first, the cancel waits, then sees `running` and is refused with an error
     that names the status. The job is never both claimed and cancelled, and a test with 300
     jobs and 8 goroutines checks that.

### Reproduce

```sh
set -a; . ./.env; set +a
export QUEUEFLOW_TEST_DATABASE_URL="$DATABASE_URL"
gofmt -l . && go vet ./... && go vet -tags=integration ./... && go build ./...
go test -race -count=1 ./...
go test -race -tags=integration -count=1 -timeout=4m ./tests/integration/...
go test -tags=integration -count=1 -v -run 'TestAJobCanBeFollowed|TestCancelAndClaimNeverBothWin' ./tests/integration/...
```

The last command prints the series count and the claimed and cancelled split for that run.
