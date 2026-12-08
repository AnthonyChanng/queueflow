> **Decisions and corrections, 2026-12-07. Read before starting QueueFlow work.**
>
> - **Decision:** PostgreSQL only: no Redis Streams, dispatcher or outbox. Rewrite `docs/PROJECT_SPEC.md`, `docs/ROADMAP.md` and `AGENTS.md` to match this spec at the start of QueueFlow work.
- **Decision (2026-12-08):** keep this spec's milestone numbers and order: M07 claim/complete/fail before M08 enqueue. M07 tests insert jobs directly, and M08 waits on the open idempotency question below. The Redis-era M03–M06 are retired, and M09 is the HTTP submission/query API kept from the earlier plan.
> - **Decision:** keep the existing schema names instead of adding duplicates: `status` (not `state`), `next_run_at` (not `run_at`), `finished_at` (not `completed_at`). `attempts`, `max_attempts`, `lease_expires_at` and `last_error` already exist. Add only what is missing: `priority`, `queue`, a worker ID and a `cancelled` state.
> - **Decision:** keep the per-claim `lease_token` for Complete, Fail and heartbeat checks, not `locked_by = workerID`. With worker IDs, a worker that loses a job and later reclaims it could still complete the old attempt.
> - **Correction:** nothing enforces state transitions today. CHECK constraints only validate a single row, so transition rules need a trigger.
> - **Open:** idempotency currently uses a global unique key plus a request fingerprint, so a different payload under the same key is a conflict. This spec's per-queue key, which always returns the existing ID, drops that check.
> - **Open:** M11's Prometheus endpoint needs `client_golang`, which conflicts with ground rule 6, or a hand-written exposition format.

# QueueFlow: Improvement Spec

Goal: finish QueueFlow as a durable, at-least-once background job queue in Go on PostgreSQL, and prove its properties (throughput, latency, no lost jobs, no double processing) with benchmarks and chaos tests committed to the repo.

## Ground rules (read first)

1. **Follow the existing milestone plan** (M07 claim query, M10 workers/leases, and so on), mapping the work below onto it. If the existing plan conflicts with this spec, stop and tell me.
2. **Every milestone ends with** passing `go test -race ./...`, passing integration tests against real PostgreSQL, a commit, and an entry in `docs/results.md`.
3. **Never invent numbers.** Benchmarks come from code in this repo (`cmd/bench`), run with a recorded command, git SHA, date, hardware, PostgreSQL version, and how PostgreSQL was hosted (Docker on the same machine counts as "same machine," so say so).
4. **The claim query must be my code in this repo.** Don't reuse the prototype from the earlier scratchpad benchmark. Write it fresh as part of M07 and test it.
5. **Teach me as you go.** After each milestone, add a "What changed and why" section to `docs/results.md`: the design choice, alternatives considered, the failure modes it handles, and 3 interview questions I should be able to answer. Stop so I can read it before the next milestone.
6. Keep dependencies minimal: standard library, `pgx`, and a migration tool already in use.

---

## Target semantics (write these into README first)

- **Delivery:** at-least-once. A job may run more than once only if a worker dies or its lease expires mid-job. Handlers must be idempotent, and the README says so.
- **Job states:** `queued → running → succeeded`, `running → queued` (retry), `running → dead` (attempts exhausted), plus `cancelled`. Database constraints enforce allowed transitions (already partly done: keep and extend them).
- **Ordering:** best-effort by `priority DESC, run_at ASC, id ASC`. No strict FIFO guarantee under concurrency; document it.

---

## M07: Claim, complete, fail

**Schema additions** (via a new migration; never edit old ones):
- `priority SMALLINT NOT NULL DEFAULT 0`
- `run_at TIMESTAMPTZ NOT NULL DEFAULT now()` for delayed jobs
- `attempts INT NOT NULL DEFAULT 0`, `max_attempts INT NOT NULL` (use the existing `ResolveMaxAttempts`)
- `locked_by TEXT`, `lease_expires_at TIMESTAMPTZ`
- `last_error TEXT`, `completed_at TIMESTAMPTZ`
- **Partial index** for claiming: `CREATE INDEX ... ON jobs (queue, priority DESC, run_at, id) WHERE state = 'queued';`

**Claim query** (one statement, batched):
```sql
WITH next AS (
  SELECT id FROM jobs
  WHERE state = 'queued' AND queue = $1 AND run_at <= now()
  ORDER BY priority DESC, run_at, id
  LIMIT $2
  FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET state = 'running', attempts = j.attempts + 1,
    locked_by = $3, lease_expires_at = now() + $4::interval
FROM next WHERE j.id = next.id
RETURNING j.*;
```

**Complete / fail:**
- `Complete(id, workerID)`: only succeeds if `state = 'running' AND locked_by = workerID`. Otherwise return `ErrLeaseLost` (another worker took over).
- `Fail(id, workerID, err)`: if `attempts < max_attempts`, set `state = 'queued'`, `run_at = now() + backoff(attempts)`, and record `last_error`. Otherwise set `state = 'dead'`.
- `backoff`: exponential with full jitter, `min(cap, base * 2^attempts) * rand[0,1)`, with base 1 s and cap 10 min, configurable. Unit-test its bounds.

**Tests**
- Integration test: 8 goroutines claim concurrently from 10,000 jobs, and every job is claimed exactly once.
- Test that a delayed job (`run_at` in the future) is not claimed early.
- Test that Complete with the wrong worker ID fails.
- Test the retry → dead path.

---

## M08: Enqueue API with idempotency

- `Enqueue(ctx, queue, payload, opts)` with options for priority, `run_at`, `max_attempts`, and `idempotency_key`.
- `idempotency_key TEXT` gets a unique index on `(queue, idempotency_key) WHERE idempotency_key IS NOT NULL`. Enqueueing the same key twice returns the existing job ID instead of failing (use `INSERT ... ON CONFLICT DO NOTHING RETURNING`, then fall back to `SELECT`).
- `EnqueueTx(ctx, tx, ...)` so callers can enqueue inside their own transaction (the "transactional outbox" pattern, a key selling point of Postgres-backed queues). Integration-test that a rolled-back transaction leaves no job.

---

## M10: Workers, leases, heartbeats, crash recovery

**Worker pool** (`worker` package):
- `Pool{Queue, Concurrency, BatchSize, LeaseDuration, PollInterval, Handler}`.
- Claims in batches, runs handlers in goroutines bounded by `Concurrency`, and passes a `context.Context` that is cancelled if the lease is lost or on shutdown.
- **Heartbeat:** while a job runs, extend `lease_expires_at` every `LeaseDuration/3`, conditional on `locked_by = me`. If the heartbeat finds the lease was lost, cancel the handler's context.
- **Reaper:** a periodic sweep (any worker can run it; use `pg_try_advisory_lock` so only one runs at a time) that moves `running` jobs with `lease_expires_at < now()` back to `queued`, or to `dead` if attempts are exhausted.
- **Graceful shutdown:** on SIGTERM, stop claiming, let in-flight jobs finish up to a drain timeout, then release unfinished jobs back to `queued` (clear `locked_by`, set `run_at = now()`).
- **Panic safety:** recover panics in handlers and treat them as `Fail`.

**Wakeups:** use `LISTEN/NOTIFY` on enqueue to wake idle workers immediately, with polling as the fallback. Make it toggleable so M12 can compare the two.

**Tests**
- Lease expiry: claim a job, don't heartbeat, advance past the lease, and the reaper requeues it.
- Heartbeat keeps a long job alive past its initial lease.
- Graceful shutdown drains in-flight jobs and returns unclaimed ones.
- Panicking handler leads to retry.

---

## M11: Observability and CLI

- `/metrics` Prometheus endpoint with:
  - queue depth by state
  - jobs processed total, by outcome
  - histograms for **enqueue-to-start** latency and **handler duration**
  - claim batch size
- `cmd/queueflow` CLI: `enqueue`, `stats`, `inspect <id>`, `retry <id>`, `cancel <id>`, `migrate`.
- Structured logs (`log/slog`) with job ID, attempt, and worker ID.

---

## M12: Benchmark and chaos harness (the resume numbers come from here)

**`cmd/bench`** with flags: `--jobs`, `--workers`, `--batch`, `--handler-ms` (simulated work, default 0), `--notify` on/off, `--prefill` (enqueue everything first vs. enqueue concurrently while consuming).

Report:
- Throughput in jobs/s, end to end.
- Enqueue-to-start latency p50 / p95 / p99.
- Claim query latency p50 / p99.
- **Correctness check after every run:** count of jobs processed ≠ 1 must be zero (use a `processed_count` column or a side table that the handler increments). Fail the benchmark if any job ran 0 or 2+ times without a recorded crash.

**Benchmark matrix:** workers ∈ {1, 4, 16, 32} × batch ∈ {1, 10} × notify ∈ {off, on}, each run 3 times. Report the median and the range. Run PostgreSQL in a separate container from the benchmark process, with CPU limits set and documented.

**Chaos test (`cmd/chaos` or a test script):**
1. Enqueue 50,000 jobs with a handler that sleeps 50–200 ms.
2. Run 4 worker **processes** (not goroutines).
3. Every 5–10 s, `kill -9` a random worker and restart it.
4. At the end, assert that **every job reached `succeeded`** (zero lost) and report how many ran more than once (allowed under at-least-once, but they must all be explained by kills).
5. Report recovery time: from the kill until the orphaned jobs are running again (it should be about the lease duration).
6. Repeat 10 times and record the results.

Commit results to `docs/benchmarks.md` with a short analysis: where the bottleneck is (CPU? row locks? WAL fsync?), and what changes with batching and NOTIFY.

**Resume bullets this enables:**
- "Sustained X jobs/s across 16 workers with p99 enqueue-to-start of Y ms and zero duplicate executions in N benchmark runs"
- "Verified zero job loss under repeated kill -9 of worker processes (10 chaos runs, 50K jobs each), with orphaned jobs recovered within the Z-second lease"

---

## M13 (stretch)

- A short design doc (`docs/design.md`) comparing QueueFlow to River, Oban, and Sidekiq: what's the same, what's simplified, and why.
- Retention: a periodic job deletes or archives `succeeded` rows older than N days, in batches, to avoid table bloat. Add a test.
- An `EXPLAIN ANALYZE` of the claim query at 1M queued rows, saved to `docs/perf/`, showing that it uses the partial index.
