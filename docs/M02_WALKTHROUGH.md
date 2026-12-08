# M02: understanding the database foundation

> **Historical note (2026-12-08):** this walkthrough describes M02 as built. QueueFlow has since become PostgreSQL-only, with no Redis or outbox. Milestone M07 removes the `outbox` table in a new migration. The constraint, transaction, and isolation lessons still apply; the outbox examples describe the earlier design. See [PROJECT_SPEC.md](PROJECT_SPEC.md).

M01 checked Go values. M02 adds a persistent PostgreSQL schema that rejects invalid rows and a repeatable way to install that schema. There is still no job submission operation, HTTP API, or executing worker.

Read the files in this order:

| File | Question it answers |
| --- | --- |
| [compose.yaml](../compose.yaml) and [.env.example](../.env.example) | How do I start the same database locally? |
| [00001_initial_schema.sql](../migrations/00001_initial_schema.sql) | What data can be stored, and which combinations are forbidden? |
| [postgres.go](../internal/store/postgres.go) | How does Go establish a bounded database connection pool? |
| [migrate.go](../migrations/migrate.go) | How do schema changes apply exactly once per recorded version? |
| [main.go](../cmd/migrate/main.go) | How does the command wire those pieces together? |
| [integration tests](../tests/integration/schema_test.go) | What evidence shows the rules hold in PostgreSQL? |

## 1. A container, a volume, and a connection URL

Compose starts PostgreSQL 18.7 using an exact image digest. The tag is readable; the digest identifies the image content. The named volume stores database files separately from the container, so removing the container without `--volumes` preserves the database.

The host-side migration command connects to `127.0.0.1:5433`. Inside the container, PostgreSQL listens on port 5432. Port mapping connects those two addresses. Binding the host side to loopback permits local development tools without exposing PostgreSQL on all interfaces.

`DATABASE_URL` tells Go which database and credentials to use. `.env.example` documents the shape; your ignored `.env` holds local values. Compose loads `.env`; Go receives exported environment variables. See the [setup commands](../README.md#start-postgresql-and-apply-migrations).

## 2. Three tables represent three different facts

| Table | Example fact |
| --- | --- |
| `jobs` | Job A is queued, has used one of three allowed attempts, and is scheduled as generation 2. |
| `job_attempts` | Attempt 1 of Job A timed out; its worker, lease token, and timestamps are retained. |
| `outbox` | Generation 2 of Job A needs a delivery at its eligible time. |

These facts change at different times. A new retry will increment the scheduling generation. Republishing a lost message will preserve that generation. An attempt will be counted only when execution is claimed. These future operations are not implemented in M02.

`jobs.id` is a UUID primary key. Attempts use `(job_id, attempt_number)` as their primary key, preventing duplicate history rows for the same execution attempt. The outbox uses an identity ID and a unique `(job_id, scheduling_generation)` pair. Foreign keys prevent attempts or dispatch records from referring to a nonexistent job. No cascading deletion or automatic retention is introduced.

## 3. Constraints protect individual rows

For example:

```sql
CHECK (max_attempts BETWEEN 1 AND 10)
CHECK (attempts BETWEEN 0 AND max_attempts)
```

The Go validation from M01 gives callers an early error. PostgreSQL constraints also protect storage when a different writer or a future bug bypasses that validation.

The lease check explicitly covers both fields: running jobs require a token and expiry; other states require both to be absent. Terminal jobs require `finished_at`, and unfinished jobs cannot have it. Attempt rows have their own statuses and finish-time rules. A failed attempt must record a separate `retryable` or `permanent` classification.

SQL has a subtle rule: a `CHECK` passes if its expression is true or unknown (`NULL`). Required columns therefore also use `NOT NULL`; paired nullable fields use explicit `IS NULL` / `IS NOT NULL` checks. A range check alone would not reject a missing value.

JSON is stored using PostgreSQL's `json` type, retaining numeric spelling for the request contract. Fingerprinting will happen before persistence in M03; neither this column nor the migration computes a fingerprint. The schema only checks the stored SHA-256 digest's 32-byte length and positive version. Byte limits also bound payloads, results, and error summaries.

The optional idempotency key has a unique constraint. Multiple SQL `NULL` values are allowed, which represents unrelated submissions without a key. Non-null keys are case-sensitive and limited to 128 bytes. The schema enforces uniqueness; comparing requests and resolving concurrent submissions arrives in M03.

## 4. Indexes support specific future queries

The migration adds three partial indexes:

| Indexed rows | Key order | Intended query |
| --- | --- | --- |
| Queued jobs | `next_run_at, id` | Find jobs eligible by time. |
| Running jobs | `lease_expires_at, id` | Find expired leases. |
| Unpublished outbox rows | `available_at, id` | Find dispatch work due by time. |

A partial index excludes rows that do not match its condition. Completed jobs, for example, do not need entries in the queued-job index. Indexes cost storage and write work, so we only add the indexes called for by these planned scans. The attempt primary key already supports lookup by its leading `job_id` column.

## 5. A migration is a recorded schema change

`go run ./cmd/migrate` reads configuration, opens the pool, and calls `migrations.Up`. The SQL file is embedded at compile time, so the command does not depend on locating a separate SQL directory at runtime.

Goose reads the recorded versions and applies pending files in order. A PostgreSQL advisory lock serializes independent migration commands. Each migration's SQL and version record run in a transaction. On a fresh database, version 1 applies; on a second run, there is no pending work.

We use pgx for the PostgreSQL connection pool. Goose consumes Go's `database/sql` interface, so the small pgx adapter lets it share that pool. The caller closes the pool; migration cleanup closes its adapter and releases the lock. Cleanup gets its own timeout because the original operation may already have been canceled.

Applied migrations are immutable by project convention. Goose records the version, not a checksum that detects edits. A correction after application belongs in a new numbered file.

## 6. The tests demonstrate atomic rollback

The transaction test performs this sequence against real PostgreSQL:

```text
BEGIN
  insert job
  insert outbox row
  attempt a duplicate outbox row -> uniqueness error
COMMIT -> the aborted transaction is rolled back

Query from outside the transaction:
  jobs = 0
  outbox rows = 0
```

This demonstrates database transaction behavior. M03 must still implement the production store method that consistently puts both writes in that transaction. A foreign key prevents an outbox row without a job, but it does not prevent a job without an outbox row.

Another test creates a deliberate table-name conflict so the migration fails after earlier `CREATE TABLE` statements. It verifies that the partial tables disappear and version 1 is not recorded. After removing the conflict, the same unapplied migration succeeds. Concurrent migration callers are also tested: one applies the migration, and the other observes it already applied.

Tests create randomly named schemas and use a restricted search path. Cleanup closes test connections before dropping only the schema that test created. Missing database configuration or connectivity causes a failure, never a skipped test.

## Interview practice

An accurate description at this milestone:

> I built a PostgreSQL foundation for a Go job queue with versioned transactional migrations, database constraints, and integration tests against a pinned container. I tested invalid state combinations, uniqueness, foreign keys, competing migration runners, and rollback of partial writes. Job submission and worker recovery are the next layers; the schema alone does not provide those guarantees.

Practice explaining these decisions:

1. Why validate in both Go and SQL? Early feedback and a final storage-level guard protect different boundaries.
2. Why does a foreign key not guarantee a job has an outbox record? It checks references from child to parent; the reverse requirement needs a transaction in the write path.
3. Why do retries and duplicate deliveries need different counters? Resending transport data must not consume another execution attempt.
4. Why use a real database for these tests? PostgreSQL itself determines constraint, locking, and rollback behavior.

Primary references: [PostgreSQL constraints](https://www.postgresql.org/docs/18/ddl-constraints.html), [JSON types](https://www.postgresql.org/docs/18/datatype-json.html), [official container](https://hub.docker.com/_/postgres), and [Goose provider](https://pressly.github.io/goose/documentation/provider/).
