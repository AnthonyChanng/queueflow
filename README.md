# QueueFlow

[![CI](https://github.com/AnthonyChanng/queueflow/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/AnthonyChanng/queueflow/actions/workflows/ci.yml)

QueueFlow is a Go project for learning how to build a durable, at-least-once background job queue on PostgreSQL.

## What works today

**M00–M02 are complete.** The current implementation provides the foundation for storing jobs:

| Area | Available now |
| --- | --- |
| Go policies | Job-status validation and attempt-limit defaults/bounds, with unit tests. |
| PostgreSQL | A pinned Compose environment, persistent storage, and constrained job, attempt, and outbox tables. |
| Migrations | A command that applies pending schema versions transactionally and serializes concurrent migration runners. |
| Verification | Local and hosted Go checks plus real PostgreSQL tests for constraints, isolation, and rollback. |

Claiming, job submission, workers, and HTTP endpoints are still planned in later [milestones](docs/ROADMAP.md). Since 2026-12-08 the design is PostgreSQL-only: workers will claim jobs directly with `FOR UPDATE SKIP LOCKED`, with no Redis or outbox. Start with the [M02 walkthrough](docs/M02_WALKTHROUGH.md) to understand the current database implementation and its tradeoffs.

## Get the code

```sh
git clone https://github.com/AnthonyChanng/queueflow.git
cd queueflow
```

You can [run the Go checks](#run-the-checks) without a database, then [start PostgreSQL](#start-postgresql-and-apply-migrations) to apply the schema and [run integration tests](#run-postgresql-integration-tests).

## Run the checks

Install **Go 1.27.4**, the version recorded in [go.mod](go.mod), from the [official Go downloads](https://go.dev/dl/). The race detector also requires a C compiler: Xcode Command Line Tools on macOS, or a working GCC/Clang toolchain on Linux. After installing, open a terminal in this directory:

```sh
go version
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
go build ./...
```

`gofmt -l .` should print nothing. Format any listed Go files and rerun the checks. `go build ./...` compiles all packages. The only command currently available is the database migration tool described below.

The baseline checks do not require a running database. M02 adds `pgx/v5` for PostgreSQL connections and Goose for migration version tracking and transaction handling; their versions are pinned in `go.mod` and checksums are recorded in `go.sum`. The module path is `github.com/anthonychanng/queueflow`; the repository need not be published to build locally.

[GitHub Actions](.github/workflows/ci.yml) runs the same formatting, vet, unit-test, race, and build checks on pushes and pull requests. A separate job runs PostgreSQL integration tests with the race detector. It reads the Go version from `go.mod`; actions are pinned to commit hashes, and PostgreSQL is pinned to the same image digest in CI and Compose. Both jobs passed on the [initial published commit](https://github.com/AnthonyChanng/queueflow/actions/runs/46801979565); the badge above links to current CI results.

## Start PostgreSQL and apply migrations

Install Docker with Compose and start its engine. From the repository root, create a local environment file if one does not already exist:

```sh
test -e .env || cp .env.example .env
```

Edit `.env` and replace `POSTGRES_PASSWORD` with a local password containing URL-safe characters, such as letters and digits. The example `DATABASE_URL` expands the other settings. `.env` is ignored by Git. These settings are for this local learning environment.

```sh
set -a
. ./.env
set +a
docker compose config --quiet
docker compose up -d --wait --wait-timeout 60
go run ./cmd/migrate
go run ./cmd/migrate
```

The first run reports one applied migration; the second reports zero. Compose reads `.env` itself, while the `set -a` / source commands export those variables for Go. The Go command does not load `.env` automatically.

PostgreSQL listens on `127.0.0.1:5433` by default so host-side Go commands can reach it. Change `POSTGRES_PORT` in `.env` if that port is occupied. The database is not published on other network interfaces. Data lives in the Compose project's `postgres_data` volume, mounted at `/var/lib/postgresql` for the PostgreSQL 18 image.

Inspect the schema using the client inside the container:

```sh
docker compose exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c '\dt'
docker compose exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c '\d jobs'
```

`jobs`, `job_attempts`, and `outbox` hold application data; `goose_db_version` records applied migrations. Migrations are embedded in the Go command, run in version order, and use a database advisory lock to serialize competing commands. Each SQL migration and its version record commit together. Add a new numbered SQL file for later changes; never edit an applied migration. Goose tracks versions, not file-content checksums. This command only migrates forward.

The current connection pool has at most four connections. Connection establishment is bounded to five seconds, statements to ten seconds, lock waits to five seconds, and idle transactions to fifteen seconds. A migration run has a thirty-second context, with a separate five-second cleanup deadline for releasing its advisory lock.

## Run PostgreSQL integration tests

After loading `.env` and starting PostgreSQL:

```sh
export QUEUEFLOW_TEST_DATABASE_URL="$DATABASE_URL"
go vet -tags=integration ./...
go test -tags=integration -count=1 -timeout=2m ./tests/integration/...
go test -race -tags=integration -count=1 -timeout=2m ./tests/integration/...
```

Tests create uniquely named schemas, set their connection search path to that schema, and remove only those schemas afterward. The database role must be able to create schemas and tables. Missing configuration or an unavailable database fails the suite; tests do not silently skip service coverage. Tests cover migration application/reruns/concurrency, failed migration rollback, schema isolation, state/count/lease constraints, uniqueness, foreign keys, and transaction rollback. They use real PostgreSQL; no Redis is needed yet.

## Stop or reset local data

```sh
docker compose down
```

This removes the container while preserving the named volume. Starting Compose again reuses that data. Changing `POSTGRES_USER`, `POSTGRES_PASSWORD`, or `POSTGRES_DB` does not reinitialize an existing volume; keep the original settings or reset disposable local data.

To **permanently delete this Compose project's local database and all its jobs**, then rebuild an empty schema:

```sh
docker compose down --volumes
docker compose up -d --wait --wait-timeout 60
go run ./cmd/migrate
```

Use this reset only for disposable development data. Integration tests clean up their own schemas and do not require a volume reset.

## Read the first package

Start with [status.go](internal/jobs/status.go), then [options.go](internal/jobs/options.go), and finally their tests. Run the tests with names and examples visible:

```sh
go test -v ./internal/jobs
```

| Rule | Behavior |
| --- | --- |
| Job state | Only `queued`, `running`, `succeeded`, and `dead` are valid. The zero value and unknown strings fail validation. |
| Omitted `max_attempts` | `ResolveMaxAttempts(nil)` returns 3. |
| Explicit `max_attempts` | A pointer to an integer from 1 through 10 returns that value. The first execution counts toward this limit. |
| Invalid `max_attempts` | Explicit zero, negative values, and values above 10 return an error. |

The pointer makes omission distinct from zero. A plain `int` has a zero value of `0`, which alone cannot say whether a caller omitted a setting or supplied an invalid zero. The resolver returns an ordinary integer after applying the rule, ready for future persistence.

Errors wrap a named sentinel, so callers can use `errors.Is(err, jobs.ErrInvalidMaxAttempts)` instead of matching error text. The table-driven tests describe boundary cases independently of the constants in the implementation, and the example is executable documentation.

`Status.Validate` checks membership in the set of states; it does not authorize state transitions. Transactional transition rules arrive with persistence. These functions work with typed Go inputs; strict JSON decoding, including rejecting explicit `null` and invalid field types, belongs to the API milestone.

## Project documents

- [Project specification](docs/PROJECT_SPEC.md): architecture, lifecycle, and reliability contract.
- [Roadmap](docs/ROADMAP.md): small milestones with testable exit criteria.
- [M02 walkthrough](docs/M02_WALKTHROUGH.md): how the database pieces fit together, with interview talking points.
- [Contributor instructions](AGENTS.md): project conventions and testing expectations.

Next is **M07: claim, complete, fail**. The PostgreSQL-only plan retired M03–M06; see the [roadmap](docs/ROADMAP.md).
