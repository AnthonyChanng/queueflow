# QueueFlow

[![CI](https://github.com/AnthonyChanng/queueflow/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/AnthonyChanng/queueflow/actions/workflows/ci.yml)

QueueFlow is a Go project for learning how to build a durable, at-least-once background job queue on PostgreSQL.

## What works today

**M00–M02 and M07–M12 are complete.** QueueFlow accepts jobs over HTTP, from Go, or from the command line, and runs them on workers. The workers renew their leases while handlers run, and they recover the jobs of workers that crash or stop. Metrics, JSON logs, and the `queueflow` command show what the queue is doing. A benchmark and a chaos test measure it and check that no job is lost:

| Area | Available now |
| --- | --- |
| Store operations | [`Enqueue` and `EnqueueTx`](internal/store/enqueue.go) add jobs, alone or inside the caller's transaction. An optional idempotency key, unique per queue, makes retries safe: the same content returns the first job, and different content is a conflict. [`Claim`](internal/store/claim.go) takes a batch of due jobs from one queue with `FOR UPDATE SKIP LOCKED`, and writes the attempt rows in the same statement. [`Complete` and `Fail`](internal/store/finalize.go) record an outcome only for the current, unexpired lease. Retries are scheduled with full-jitter backoff. [`Heartbeat`, `Release`, and `RecoverExpired`](internal/store/lease.go) renew, give back, and recover leases. |
| Workers | [`cmd/worker`](cmd/worker/main.go) claims due jobs from one queue and runs up to `QUEUEFLOW_CONCURRENCY` handlers at once. Heartbeats renew each lease every lease/3. Every worker returns expired leases to the queue. Shutdown drains running jobs, then releases the rest. A panicking handler fails only its own attempt. New jobs wake idle workers through `LISTEN/NOTIFY`, with polling as the fallback. See [Run a worker](#run-a-worker). |
| HTTP API | [`cmd/api`](cmd/api/main.go) handles submission with an `Idempotency-Key` header, job and attempt lookup, and health and readiness checks. It decodes requests strictly and maps errors to stable codes. See [Run the API](#run-the-api). |
| Command line | [`cmd/queueflow`](cmd/queueflow/main.go) adds, counts, inspects, cancels, and retries jobs, and applies migrations. It uses the same store operations as the API and the workers. See [Use the queueflow command](#use-the-queueflow-command). |
| Metrics and logs | Workers and the API serve Prometheus metrics at `/metrics`: attempts by outcome, how long jobs waited to start, handler duration, claim batch size, recovered leases, and queue depth by state. No label holds a job ID, a worker ID, or error text, so the number of series does not grow with the number of jobs. Logs are JSON lines with the job ID, attempt, and worker ID. See [Metrics and logs](#metrics-and-logs). |
| Benchmarks and chaos runs | [`cmd/bench`](cmd/bench/main.go) measures throughput, start latency, and claim latency against a real PostgreSQL, and kills worker processes under load. Every run ends by checking that each job ran the number of times it should have, using a count the handler keeps itself. Measured on a laptop with PostgreSQL limited to 4 CPUs: 3,170 jobs/s at best, a start within 1 ms with `LISTEN/NOTIFY`, and no job lost in 132 kills over 500,000 jobs. See [Benchmarks and chaos runs](#benchmarks-and-chaos-runs). |
| PostgreSQL | A pinned Compose environment and persistent storage. The job and attempt tables have constraints, queues, priorities, and a claim index. Triggers reject illegal state transitions, even from raw SQL. |
| Go policies | Job states, attempt limits, queue names, error classes, error-text limits, and [backoff](internal/jobs/backoff.go), with table-driven tests. |
| Migrations | A command that applies pending schema versions transactionally and serializes concurrent migration runners. |
| Verification | Local and hosted Go checks, and real PostgreSQL tests. These include 8 concurrent claimers over 10,000 jobs, lease checks, retry limits, rollback, and illegal transitions. A process test kills a real worker with `kill -9` mid-job and checks that another worker finishes the job. Another test follows one flaky job through the logs, its attempt history, and the metrics. The benchmark's own check was tested by planting five bugs, and each made a run fail. |

Every milestone on the [roadmap](docs/ROADMAP.md) is built except the optional M13. The numbers above come from one laptop, and [docs/benchmarks.md](docs/benchmarks.md) says what they do and do not show. There is no authentication, so keep the API and the metrics addresses on loopback. The design is PostgreSQL-only, with no Redis or outbox. [docs/results.md](docs/results.md) explains each milestone's design choices and alternatives, with interview questions.

**Delivery semantics:**
- **At-least-once.** A job can run more than once if a worker dies or its lease expires mid-job, so handlers must be idempotent.
- **Ordering** is best effort by `priority DESC, next_run_at, id`. There is no strict FIFO under concurrency.
- **States:** jobs go `queued → running → succeeded`, `running → queued` (retry), `running → dead`, and `queued → cancelled`. `succeeded`, `dead`, and `cancelled` are final. To run a dead or cancelled job again, `queueflow retry` adds a new job that copies it.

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

`gofmt -l .` should print nothing. Format any listed Go files and rerun the checks. `go build ./...` compiles all packages, including the five commands: `cmd/migrate`, `cmd/api`, `cmd/worker`, `cmd/queueflow`, and `cmd/bench`.

The baseline checks do not require a running database. M02 adds `pgx/v5` for PostgreSQL connections and Goose for migration version tracking and transaction handling; their versions are pinned in `go.mod` and checksums are recorded in `go.sum`. M11's tests read the metrics output with Prometheus's own parser (`prometheus/common`). Only tests import it: no command links any Prometheus code. The module path is `github.com/anthonychanng/queueflow`; the repository need not be published to build locally.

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

On an empty database the first run reports four applied migrations, and the second reports zero. `go run ./cmd/queueflow migrate` does the same. An older database reports only the versions it is missing. Compose reads `.env` itself, while the `set -a` / source commands export those variables for Go. The Go command does not load `.env` automatically.

PostgreSQL listens on `127.0.0.1:5433` by default so host-side Go commands can reach it. Change `POSTGRES_PORT` in `.env` if that port is occupied. The database is not published on other network interfaces. Data lives in the Compose project's `postgres_data` volume, mounted at `/var/lib/postgresql` for the PostgreSQL 18 image.

Inspect the schema using the client inside the container:

```sh
docker compose exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c '\dt'
docker compose exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c '\d jobs'
```

`jobs` and `job_attempts` hold application data; `goose_db_version` records applied migrations. Migration 00002 removed the M02 `outbox` table. Migrations are embedded in the Go command, run in version order, and use a database advisory lock to serialize competing commands. Each SQL migration and its version record commit together. Add a new numbered SQL file for later changes; never edit an applied migration. Goose tracks versions, not file-content checksums. This command only migrates forward.

The API and migration pools have at most four connections. A worker's pool has its concurrency plus three: one per handler, and one each for claiming, listening, and lease recovery. Connection establishment is bounded to five seconds, statements to ten seconds, lock waits to five seconds, and idle transactions to fifteen seconds. A migration run has a thirty-second context, with a separate five-second cleanup deadline for releasing its advisory lock.

## Run the API

After [applying migrations](#start-postgresql-and-apply-migrations), with `.env` loaded:

```sh
go run ./cmd/api    # listens on 127.0.0.1:8080; set QUEUEFLOW_HTTP_ADDR to change it
```

In another terminal:

```sh
curl -i -X POST localhost:8080/v1/jobs -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"kind":"numbers.aggregate","payload":{"numbers":[1,2,3]}}'
curl localhost:8080/v1/jobs/<job_id>
curl localhost:8080/v1/jobs/<job_id>/attempts
curl localhost:8080/readyz
```

- The first `POST` returns `202 Accepted` with the job ID, once the job has committed.
- Repeating it with the same `Idempotency-Key` returns `200` and the same ID. Different content under the same key returns `409`.
- Supported kinds are `numbers.aggregate`, `demo.flaky`, and `demo.sleep` ([catalog](internal/catalog/kinds.go)).
- The full request and error contract is in the [spec](docs/PROJECT_SPEC.md#http-api-m09).
- `GET /metrics` reports how many jobs are in each state; see [Metrics and logs](#metrics-and-logs).
- The API has no authentication yet, so keep it on loopback.
- Jobs stay `queued` until a worker runs them; see the next section.

## Run a worker

With `.env` loaded and migrations applied:

```sh
go run ./cmd/worker
```

Submit jobs through [the API](#run-the-api) or with `Store.Enqueue` from Go. Each job's status then moves to `succeeded` or `dead`, and `GET /v1/jobs/<job_id>/attempts` shows every attempt. Try `demo.flaky` with `{"fail_times":2}` to watch retries, and `demo.sleep` with `{"ms":5000}` to try a shutdown mid-job.

| Variable | Default | Meaning |
| --- | --- | --- |
| `QUEUEFLOW_QUEUE` | `default` | The queue to claim from |
| `QUEUEFLOW_CONCURRENCY` | `4` | Handlers running at once |
| `QUEUEFLOW_BATCH` | the concurrency | Most jobs per claim (at most 100) |
| `QUEUEFLOW_LEASE` | `30s` | How long a job is owned without a heartbeat. Heartbeats run every third of this. |
| `QUEUEFLOW_POLL` | `1s` | How long an idle worker waits before claiming again |
| `QUEUEFLOW_REAP` | `5s` | How often the worker recovers expired leases |
| `QUEUEFLOW_DRAIN` | `10s` | How long shutdown waits for running jobs before releasing them |
| `QUEUEFLOW_NOTIFY` | `true` | Listen for new-job notifications. The API's own `QUEUEFLOW_NOTIFY` (also `true` by default) controls sending them. |
| `QUEUEFLOW_WORKER_ID` | host-pid-random | Name recorded on each attempt |
| `QUEUEFLOW_METRICS_ADDR` | not served | Address for this worker's `GET /metrics`, such as `127.0.0.1:9100`. Port `0` picks a free port and logs it. |
| `QUEUEFLOW_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error`. The API reads it too. |

- The first SIGINT or SIGTERM starts a graceful shutdown; a second one exits at once.
- After a crash or `kill -9`, the worker's jobs run again once their leases expire: up to the lease plus one recovery interval.
- A job can run more than once, so handlers must be idempotent. The built-in kinds are.
- The worker refuses to start if the database is missing migrations, if its metrics address is busy, or if the log level is not one it knows.

## Use the queueflow command

`queueflow` is the operator's tool. It reads `DATABASE_URL` and works on the database directly, so the API does not have to be running. With `.env` loaded and migrations applied:

```sh
go run ./cmd/queueflow enqueue -kind demo.flaky -payload '{"fail_times":2}'
go run ./cmd/queueflow stats
go run ./cmd/queueflow inspect <job_id>
```

| Command | What it does |
| --- | --- |
| `enqueue -kind K -payload JSON` | Adds a job and prints its ID. Options: `-queue`, `-priority`, `-max-attempts`, `-delay 30s` or `-run-at 2026-12-09T10:00:00Z`, and `-key` for an idempotency key. `-payload -` reads the payload from standard input. The job gets the same checks as one sent to the API, including the list of supported kinds. |
| `stats [-json]` | Counts each queue's jobs by state. `DUE` is the part of `QUEUED` that could run now. `OLDEST DUE` is how long the longest-waiting of those has waited, which shows whether workers are keeping up. |
| `inspect [-json] <job_id>` | Shows one job and each of its attempts: the worker, the start time, how long it took, and the error. |
| `cancel <job_id>` | Cancels a queued job, including one waiting to retry. A job that is running or finished is refused. |
| `retry <job_id>` | Runs a dead or cancelled job again, as a new job with the same queue, kind, payload, priority, and attempt limit. It prints the new job's ID. |
| `migrate` | Applies pending migrations, like `go run ./cmd/migrate`. |

This is `inspect` for a `demo.flaky` job that failed twice and then succeeded, from a real run:

```text
Job         00c97572-896f-4dc8-877e-3ae7a185e016
Queue       default
Kind        demo.flaky
Status      succeeded
Priority    0
Attempts    3 of 3
Created     2026-12-08T23:04:20.016Z
Finished    2026-12-08T23:04:25.091Z
Last error  planned failure on attempt 2 of 2
Result      {"attempt":3}

ATTEMPT  STATUS     WORKER    STARTED                   TOOK  ERROR
1        failed     worker-a  2026-12-08T23:04:20.019Z  4ms   retryable: planned failure on attempt 1 of 2
2        failed     worker-a  2026-12-08T23:04:21.069Z  7ms   retryable: planned failure on attempt 2 of 2
3        succeeded  worker-a  2026-12-08T23:04:25.087Z  5ms   -
```

- **Output.** The result goes to standard output, and notes and errors go to standard error, so a script can capture a job ID with `id=$(queueflow enqueue ...)`.
- **Exit status.** `0` means done. `1` means the command ran and failed, such as an unknown job ID or a job that cannot be cancelled. `2` means the command line was wrong and nothing was attempted.
- **Retry makes a copy.** A finished job never changes, so its attempts stay on record. The new job starts with zero attempts and no idempotency key, and the two are linked: `inspect` and `GET /v1/jobs/{id}` show `retried_as` on the old job and `retry_of` on the new one. A job has at most one retry, so running `retry` twice prints the same ID. To run the work a third time, retry the copy.
- **Keys and delays.** `-delay` cannot be used with `-key`. A delay gives a new run time on every run, and the run time is part of what a key is compared on, so a repeat would conflict. Use `-run-at` with a key.
- **Access.** Anyone who can run this command with the database's credentials can add, cancel, and retry jobs. It has no separate permissions.

## Metrics and logs

A worker serves its metrics when it is given an address. The API serves the queue's depth on its own port:

```sh
QUEUEFLOW_METRICS_ADDR=127.0.0.1:9100 go run ./cmd/worker
curl -s localhost:9100/metrics    # what this worker has done
curl -s localhost:8080/metrics    # how many jobs are in each state
```

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `queueflow_jobs_processed_total` | counter | `queue`, `kind`, `outcome` | Attempts this worker finished. The outcome is `succeeded`, `retried`, `dead`, `released` (given back at shutdown), `lease_lost`, or `error` (the outcome could not be recorded). |
| `queueflow_job_wait_seconds` | histogram | `queue` | Time from a job becoming due to a worker claiming it, measured by PostgreSQL's clock. For a job with no delay this is its enqueue-to-start time. |
| `queueflow_handler_duration_seconds` | histogram | `queue`, `kind` | How long a handler ran for one attempt. |
| `queueflow_claim_batch_size` | histogram | `queue` | Jobs returned by one claim. The `0` bucket counts claims that found nothing. |
| `queueflow_leases_recovered_total` | counter | `result` | Expired leases this worker took back: `requeued` or `dead`. |
| `queueflow_queue_jobs` | gauge | `queue`, `state` | Jobs in each state. The API reads this from PostgreSQL at every scrape. |

After the flaky job above, a job that died, and its retry, the worker's page included these lines:

```text
queueflow_jobs_processed_total{queue="default",kind="demo.flaky",outcome="dead"} 2
queueflow_jobs_processed_total{queue="default",kind="demo.flaky",outcome="retried"} 2
queueflow_jobs_processed_total{queue="default",kind="demo.flaky",outcome="succeeded"} 1
```

- **Labels stay bounded.** A label never holds a job ID, a worker ID, or error text. Those go to the logs. A kind that is not in the worker's catalog is counted as `other`. Every series is created at zero when the worker starts: with the three built-in kinds a worker serves 113 series, however many jobs it runs.
- **Queue depth grows with the number of queues.** It has five series for each queue that has a job. Whoever submits a job chooses its queue name, so do not let untrusted clients choose queue names.
- **Each worker reports its own work.** Add the workers together in Prometheus. Queue depth describes the database, so the API reports it once.
- **A worker serves metrics only when `QUEUEFLOW_METRICS_ADDR` is set.** Several workers on one host cannot share a default port.
- **A failed scrape fails completely.** If the API cannot read PostgreSQL, `/metrics` returns `500` instead of a page with the queue depth missing, which would read as "no jobs".
- **No client library.** [internal/metrics](internal/metrics/metrics.go) writes the Prometheus text format itself, and the tests check it with Prometheus's own parser.
- The metrics addresses have no authentication, so keep them on loopback.

Logs are JSON, one object per line, on standard error, with times in UTC. The API logs each accepted job, and a worker logs one line per finished attempt. Searching the logs for a job's ID gives its history:

```sh
go run ./cmd/worker 2>worker.log
grep <job_id> worker.log
```

```text
{"time":"2026-12-08T23:04:20.027598Z","level":"INFO","msg":"attempt failed","worker_id":"worker-a","queue":"default","job_id":"00c97572-896f-4dc8-877e-3ae7a185e016","kind":"demo.flaky","attempt":1,"duration_ms":0,"status":"queued","class":"retryable","code":"","error":"planned failure on attempt 1 of 2"}
{"time":"2026-12-08T23:04:21.081389Z","level":"INFO","msg":"attempt failed","worker_id":"worker-a","queue":"default","job_id":"00c97572-896f-4dc8-877e-3ae7a185e016","kind":"demo.flaky","attempt":2,"duration_ms":0,"status":"queued","class":"retryable","code":"","error":"planned failure on attempt 2 of 2"}
{"time":"2026-12-08T23:04:25.097608Z","level":"INFO","msg":"job succeeded","worker_id":"worker-a","queue":"default","job_id":"00c97572-896f-4dc8-877e-3ae7a185e016","kind":"demo.flaky","attempt":3,"duration_ms":0}
```

The `attempt` and `worker_id` in a log line match a row of `queueflow inspect`. Payloads and results are never logged.

## Benchmarks and chaos runs

[docs/benchmarks.md](docs/benchmarks.md) has every table, the setup, the commands, and the analysis. The raw results are in [docs/bench/](docs/bench). In short, on a MacBook Air (Apple M2) with PostgreSQL in its own container limited to 4 CPUs and 2 GiB, at commit `9842d1b`:

| Question | Measured |
| --- | --- |
| How fast do workers drain a backlog? | 3,170 jobs/s at best (2,988 to 3,215 over three runs), with 4 workers of 10 handlers each and claims of up to 10 jobs. One worker reached 2,294. |
| Do more workers help? | No. 16 workers were no faster than 4, and 32 were slower (1,185 to 1,710 jobs/s). PostgreSQL's 4 CPUs were full, and completions waited for row locks that other workers' claims held. |
| How long does a job wait for an idle worker? | With `LISTEN/NOTIFY`, 0.84 ms at the median and 33 ms at p99, at 100 jobs/s. With polling once a second, 509 ms and 994 ms. |
| What does `NOTIFY` cost? | Enqueuing as fast as possible while 4 workers ran reached 1,336 jobs/s with it and 3,873 without. |
| Is a job lost when workers are killed? | No. In ten runs of 50,000 jobs, with a worker process killed every 5 to 10 s, 132 kills lost none. 2,038 jobs ran more than once, and a recorded kill explains each. |
| How soon is a killed worker's job back? | 2.0 to 2.1 s after the kill at the median, with a 2 s lease. With handler slots free it was running again 1.5 to 1.9 s after the kill. Behind a backlog it waits its turn, which took a median of 41 to 55 s in those runs. |

These are one laptop's numbers. Its disk syncs in 74 microseconds, which may not be a durable sync, and the benchmark shares the machine with PostgreSQL.

To run one yourself, start the benchmark's own PostgreSQL. It has fixed CPU and memory limits and a separate volume, so a run never touches the development database:

```sh
docker compose --profile bench up -d --wait postgres-bench
set -a; . ./.env; set +a
go build -o /tmp/bench ./cmd/bench
/tmp/bench run -prefill -notify=false -jobs 20000 -workers 4 -batch 10
```

```text
drain: 20,000 jobs, 4 workers, batch 10, notify off
  enqueue      8,127 jobs/s for 2.5s
  throughput   3,215 jobs/s over 6.2s
  start        p50 4,345 ms, p95 5,985 ms, p99 6,150 ms (insert to first claim)
  claims       6,851 with jobs (2.9 jobs each), p50 2.95 ms, p99 9.37 ms; 3 empty
  sessions     in a transaction, waiting for the client 60%, LWLock:WALWrite 18%, running on a CPU 10%, Client:ClientRead 4%
  check        20,000 succeeded; ran once 20,000, more than once 0, never 0; 20,000 attempts
```

That output is one of the saved runs. The last line is the check: a run fails, with exit code 1, if any job ran a number of times it should not have.

`bench` reads `QUEUEFLOW_BENCH_DATABASE_URL`, which [.env.example](.env.example) sets for the `postgres-bench` container. If your `.env` is older than that line, copy the last three lines of `.env.example` into it. Each run works in a schema of its own and drops it at the end.

| Command | What it does |
| --- | --- |
| `bench run -prefill ...` | Enqueues every job, then starts the workers: how fast a backlog drains. |
| `bench run -rate 100 ...` | Enqueues while the workers run, at a fixed rate or as fast as possible: how long a job waits to start. |
| `bench chaos` | Runs 50,000 jobs on 4 worker processes and kills one every 5 to 10 s. It fails unless every job succeeded and a kill explains every repeated run. |
| `bench report FILE...` | Prints Markdown tables from results saved with `-out FILE`, with the median and range over repeated runs. |

`bench run -h` and `bench chaos -h` list the flags. [`scripts/bench.sh`](scripts/bench.sh) runs every measurement in docs/benchmarks.md.

## Run PostgreSQL integration tests

After loading `.env` and starting PostgreSQL:

```sh
export QUEUEFLOW_TEST_DATABASE_URL="$DATABASE_URL"
go vet -tags=integration ./...
go test -tags=integration -count=1 -timeout=2m ./tests/integration/...
go test -race -tags=integration -count=1 -timeout=2m ./tests/integration/...
```

Tests create uniquely named schemas, set their connection search path to that schema, and remove only those schemas afterward. The database role must be able to create schemas and tables. Missing configuration or an unavailable database fails the suite; tests do not silently skip service coverage. The M02 tests cover:
- migration application, reruns, and concurrency, and failed-migration rollback;
- schema isolation;
- state, count, and lease constraints, uniqueness, foreign keys, and transaction rollback.

M07's [claim_test.go](tests/integration/claim_test.go) adds:
- concurrent claiming of 10,000 jobs, with due times, attempt limits, priority, and queue isolation;
- rejection of wrong, stale, and expired leases;
- retry to dead, and permanent failure;
- persisted backoff and error-text limits;
- rollback when finalization fails, and illegal transitions in raw SQL.

M08's [enqueue_test.go](tests/integration/enqueue_test.go) adds:
- concurrent identical submissions that create one job;
- conflicts on reused keys, and per-queue key scope;
- `EnqueueTx` commit and rollback together with the caller's own rows.

M09's [api_test.go](tests/integration/api_test.go) adds HTTP tests:
- `202` only after the commit, and a retry after a lost response;
- every validation error;
- lookups, `404`s, health, and readiness.

M10 adds:
- [lease_test.go](tests/integration/lease_test.go): heartbeats, release, recovery of expired leases, and notifications;
- [worker_test.go](tests/integration/worker_test.go): the worker loop, covering retries, panics, lease loss, a blocked heartbeat, drain and release, notification wake-up, and three workers sharing a queue;
- [process_test.go](tests/integration/process_test.go): the real `cmd/worker` binary, killed with SIGKILL mid-job, drained on SIGTERM, and refused against an old schema.

M11 adds:
- [admin_test.go](tests/integration/admin_test.go): queue counts, cancel (including 300 jobs that claimers and cancellers compete for), and retry (16 concurrent retries create one copy);
- [observability_test.go](tests/integration/observability_test.go): one flaky job followed through logs, attempt history, and metrics; a fixed set of series; queue depth from the API; and the real worker binary serving `/metrics`;
- [cli_test.go](tests/integration/cli_test.go): every `queueflow` command against a real schema, and the built binary's output and exit status.

M12's [bench_test.go](tests/integration/bench_test.go) adds:
- the built `cmd/bench` draining a backlog, measuring what notifications change, and killing worker processes;
- ten cases for the rule that decides whether a kill explains a repeated run, eight of which the check must refuse;
- the lock wait that slows many workers down, reproduced step by step.

These tests use real time, with leases as short as 400 ms. Run them on a machine that stays awake: if the computer sleeps during a run, the database container's clock jumps forward when it wakes, leases expire early, and a timing test can fail.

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

The benchmark's PostgreSQL has its own container and volume. [docs/benchmarks.md](docs/benchmarks.md#measure-it-again) has the commands that remove only those.

## Read the code

Read the code in this order:
1. [internal/jobs](internal/jobs) for the policies. Start with [status.go](internal/jobs/status.go) and [options.go](internal/jobs/options.go).
2. [claim.go](internal/store/claim.go), [finalize.go](internal/store/finalize.go), and [lease.go](internal/store/lease.go) for the SQL.
3. [00002_postgres_only_claims.sql](migrations/00002_postgres_only_claims.sql) for the schema changes and triggers.
4. [worker.go](internal/worker/worker.go) for the claim loop, heartbeats, recovery, and shutdown.
5. [metrics.go](internal/metrics/metrics.go) for the metrics format, and [worker/metrics.go](internal/worker/metrics.go) for what the worker counts and why its labels are bounded.
6. [admin.go](internal/store/admin.go) for cancel and retry, and [cli.go](internal/cli/cli.go) for the command that calls them.
7. [bench.go](internal/bench/bench.go) for how a benchmark run is measured and checked, and [chaos.go](internal/bench/chaos.go) for the kill loop and the rule that decides whether a repeated run is explained.

The comments explain the locking and ordering decisions. Run the policy tests with names and examples visible:

```sh
go test -v ./internal/jobs
```

| Rule | Behavior |
| --- | --- |
| Job state | Only `queued`, `running`, `succeeded`, `dead`, and `cancelled` are valid. The zero value and unknown strings fail validation. |
| Omitted `max_attempts` | `ResolveMaxAttempts(nil)` returns 3. |
| Explicit `max_attempts` | A pointer to an integer from 1 through 10 returns that value. The first execution counts toward this limit. |
| Invalid `max_attempts` | Explicit zero, negative values, and values above 10 return an error. |
| Retry delay | `Backoff.Delay(attempts)` is a random fraction of `min(cap, base × 2^attempts)`. The defaults are a 1 s base and a 10 min cap. |
| Failure class | `retryable` retries until `max_attempts` is used up; `permanent` ends the job at once. |

The pointer makes omission distinct from zero. A plain `int` has a zero value of `0`, which alone cannot say whether a caller omitted a setting or supplied an invalid zero. The resolver returns an ordinary integer after applying the rule, ready for future persistence.

Errors wrap a named sentinel, so callers can use `errors.Is(err, jobs.ErrInvalidMaxAttempts)` instead of matching error text. The table-driven tests describe boundary cases independently of the constants in the implementation, and the example is executable documentation.

`Status.Validate` checks membership in the set of states; it does not authorize state transitions. Database triggers enforce transitions (migration 00002). These functions work with typed Go inputs; strict JSON decoding, including rejecting explicit `null` and invalid field types, belongs to the API milestone.

## Project documents

- [Project specification](docs/PROJECT_SPEC.md): architecture, lifecycle, and reliability contract.
- [Roadmap](docs/ROADMAP.md): small milestones with testable exit criteria.
- [Results log](docs/results.md): evidence for each milestone, its design choices and alternatives, and interview questions.
- [Benchmarks and chaos runs](docs/benchmarks.md): what was measured, on what, how to measure it again, and where the time goes.
- [M02 walkthrough](docs/M02_WALKTHROUGH.md): how the database pieces fit together, with interview talking points. The outbox it describes was removed in M07.
- [Contributor instructions](AGENTS.md): project conventions and testing expectations.

What is left is **M13**, which is optional: a design note comparing QueueFlow with other queues, a retention job for old rows, and a look at the claim query on a large table. [docs/benchmarks.md](docs/benchmarks.md#what-the-results-suggest-changing) lists what the measurements suggest changing first. The PostgreSQL-only plan retired M03–M06; see the [roadmap](docs/ROADMAP.md).
