# Results log

One entry per milestone. Each entry records what was built, the evidence that it works (commands
and their output), and a "What changed and why" section: the design choices, the alternatives,
the failure modes handled, and three interview questions. Numbers here come from commands that
were actually run. Performance numbers wait for the benchmark harness in M12.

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
| Code | commit `4cb14af` on branch `improvements` |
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
