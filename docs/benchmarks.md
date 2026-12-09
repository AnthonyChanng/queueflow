# Benchmarks and chaos runs

This page records what `cmd/bench` measured, on what, and how to measure it again. Every number
comes from a file in [`docs/bench/`](bench/). The result tables were printed by `bench report`
from those files, and the smaller tables in the analysis are worked out from the same files.
Nothing is estimated.

## What the runs show

All numbers are from one laptop, with PostgreSQL limited to 4 CPUs in its own container and
handlers that do no work unless stated.

- **Throughput.** The best setup drained a backlog at **3,170 jobs/s** (2,988 to 3,215 over three
  runs): 4 workers with 10 handlers each, taking up to 10 jobs per claim. One worker reached 2,294.
- **More workers did not help.** 16 workers were no faster than 4, and 32 were slower, at 1,185
  to 1,710 jobs/s by setup. PostgreSQL's 4 CPUs were full, and completions waited behind other
  workers' claims for row locks. [Where the time goes](#where-the-time-goes) has the evidence.
- **Batching.** Claims of up to 10 jobs instead of 1 raised throughput by 55% with one worker and
  36% with four. A claim took 2.7 to 2.9 jobs on average, not 10.
- **Start latency.** At 100 jobs/s, a job waited 0.84 ms (median) and 33 ms (p99) for an idle
  worker with `LISTEN/NOTIFY`. With polling once a second it waited 509 ms and 994 ms.
- **NOTIFY has a price under load.** Enqueuing as fast as possible while 4 workers ran reached
  1,336 jobs/s with notifications and 3,873 without. With 16 workers it was 822 and 2,609.
- **Crash recovery.** Ten runs of 50,000 jobs, with a worker process killed every 5 to 10 s: 132
  kills, **no job lost**, and every one of the 2,038 jobs that ran more than once is explained by
  a recorded kill. A killed worker's jobs were back in the queue 2.0 to 2.1 s after the kill
  (median), which is the 2 s lease.
- **Every run was checked.** All 139 runs on this page, 2,718,480 jobs, passed the check that
  each job ran the number of times it should have. No run saw a clock step.

## What it was measured on

| | |
| --- | --- |
| Computer | MacBook Air (Mac14,2), Apple M2, 8 cores (4 performance, 4 efficiency), 8 GB of memory, macOS 27.0 |
| Docker | Docker Desktop, Engine 29.8.0. Its Linux VM has 8 CPUs and 3.8 GiB of memory |
| PostgreSQL | 18.7, the image pinned in [`compose.yaml`](../compose.yaml), in the `postgres-bench` container: **4 CPUs, 2 GiB of memory**, its own volume |
| PostgreSQL settings | Defaults, except `max_connections=500` and `max_wal_size=256MB` |
| Benchmark process | Go 1.27.4, on the host, outside Docker. It reaches PostgreSQL over TCP on `127.0.0.1:5434` |
| QueueFlow | Commit `9842d1b`, built with `go build` from a clean tree |
| When | 2026-12-09, 00:11 to 01:03 UTC |

Each result records these again, read from the running system. `bench report` prints them:

- QueueFlow revision: `9842d1b789782c0d93c6c439a36f379e5854d356`
- Benchmark process: go1.27.4 on darwin/arm64, 8 CPUs
- PostgreSQL: 18.7 (Debian 18.7-1.pgdg12+5), container limited to 4 CPUs and 2.0 GiB of memory
- PostgreSQL settings: fsync=on, full_page_writes=on, max_connections=500, max_wal_size=256MB, shared_buffers=128MB, synchronous_commit=on, wal_level=replica, wal_sync_method=fdatasync

Three things about this setup shape the numbers:

- **The benchmark and PostgreSQL share one laptop.** PostgreSQL may use 4 of the 8 cores. The
  benchmark process, which runs every worker and handler, has the rest, along with whatever
  else the laptop was doing. Other programs were open during the runs.
- **A disk sync here is fast, and is not the same promise as on a server.** `pg_test_fsync` in
  the container measured 13,534 `fdatasync` calls a second, 74 microseconds each
  ([output](bench/pg_test_fsync.txt)). The container's disk is a file in Docker Desktop's VM,
  and this page does not show that a sync there reaches the laptop's SSD. A disk that takes
  longer to sync would make every commit slower.
- **`max_wal_size` is 256 MB, a quarter of the default.** The laptop had about 4 GB of free
  disk, and this caps how much WAL PostgreSQL keeps. It also makes checkpoints more frequent,
  which can only lower the numbers.

## Measure it again

```sh
docker compose --profile bench up -d --wait postgres-bench
set -a; . ./.env; set +a          # sets QUEUEFLOW_BENCH_DATABASE_URL, as in .env.example
git status --short                 # should print nothing: each result records the commit
scripts/bench.sh /tmp/bench-results
go run ./cmd/bench report /tmp/bench-results/matrix.jsonl
```

[`scripts/bench.sh`](../scripts/bench.sh) holds the exact command behind every table. It takes
the names of the parts to run: `matrix`, `latency`, `flow`, `commit`, `work`, `chaos`, `spare`,
`shape`, `interleave`. With none, it runs them all, which took about 49 minutes in all here. It
skips a setup whose runs are already in the output directory, so it can be stopped and started
again.

One run by hand:

```sh
go build -o /tmp/bench ./cmd/bench
/tmp/bench run -prefill -jobs 20000 -workers 4 -batch 10 -concurrency 10
/tmp/bench chaos -jobs 50000 -seed 1
```

`bench` reads only `QUEUEFLOW_BENCH_DATABASE_URL`. It does not fall back to `DATABASE_URL`,
so a measurement never lands on the development database by accident. Each run creates a schema
named `qf_bench_…`, applies the migrations to it, and drops it at the end.

To remove the benchmark database afterwards, without touching the development one:

```sh
docker compose --profile bench rm --stop --force postgres-bench
docker volume rm queueflow_postgres_bench_data
```

Do not use `docker compose down --volumes` for this. It deletes the development database too.

## How a run works

**Workers.** `-workers N` starts N real workers ([`internal/worker`](../internal/worker/worker.go))
inside the benchmark process. Each has its own claim loop, its own listener, and its own
connection pool, sized as `cmd/worker` sizes it: one connection per handler and three more.
`-concurrency` is how many handlers each worker runs at once, and `-batch` is the most jobs one
claim may take. Unless a table says otherwise, every worker runs up to **10 handlers**, so total
concurrency is 10 × workers, and batch 1 and batch 10 differ only in the size of a claim.

**Jobs.** Each job has a small payload and a handler that returns at once, unless a table says
the handler takes time. So the numbers are the cost of the queue itself: enqueue, claim, record
the attempt, complete.

**Two workloads.**

- A **drain** (`-prefill`) enqueues every job, then starts the workers. Throughput is jobs
  divided by the time from the first claim to the last job finishing.
- A **flow** enqueues while the workers run, from 8 connections, either as fast as it can or at
  a fixed rate (`-rate`). It measures how long a job waits to start. Its span runs from the
  first insert to the last job finishing.

**Where each number comes from.**

| Number | Source |
| --- | --- |
| Jobs/s | Timestamps PostgreSQL wrote in the job and attempt rows. Only PostgreSQL's clock is used, so no figure compares two clocks |
| Start latency | `started_at` of a job's first attempt minus the job's `created_at`: insert to claim |
| Claim latency | How long the worker waited for `store.Claim`, timed in the worker around the call. It includes the network round trip and the commit. Only claims that returned jobs count |
| Jobs per claim | Jobs returned, divided by the claims that returned any |
| Enqueue jobs/s | Jobs divided by how long the benchmark took to insert them, on the benchmark's clock |
| PostgreSQL CPUs in use | CPU seconds used by every process in the container, from its cgroup, divided by the run's length. 4.00 would be the whole limit |
| Throttled s per s | How long the kernel held the container's processes back because they had used up the 4-CPU limit, per second of the run |
| Benchmark CPUs in use | CPU seconds of the benchmark process, divided by the run's length |
| WAL bytes per job | How far PostgreSQL's write-ahead log advanced during the run, divided by the jobs |
| Session states | Samples of `pg_stat_activity` every 25 ms for the benchmark's own sessions, leaving out idle ones. "Running on a CPU" is PostgreSQL's `active` with no wait event. "In a transaction, waiting for the client" is PostgreSQL's `idle in transaction` |

**The check at the end of every run.** A run is a result only if every job ran the right number
of times. The benchmark's handler counts its own runs, so the check does not rest on the rows
the queue wrote about itself. A run with no kills fails unless:

- every job's handler ran exactly once;
- every job is `succeeded`;
- the queue recorded exactly one attempt per job, and each succeeded.

[Does the check catch bugs?](#does-the-check-catch-bugs) shows it failing on five planted bugs.

**Clock steps.** Leases and every timing use PostgreSQL's wall clock. When a laptop sleeps, that
clock jumps forward on wake. The benchmark compares the host's and the database's wall clocks
with a steady clock throughout each run. A run in which either moved by more than 500 ms is
marked not usable, is left out of the tables, and is repeated. None of the 139 runs here was.

**Three runs.** Every setup ran three times unless a table says otherwise. Tables give the
median, with the lowest and highest in brackets.

## Throughput: draining a backlog

20,000 jobs are enqueued, then the workers start. Results:
[`matrix.jsonl`](bench/matrix.jsonl).

| Setup | Workers | Batch | Notify | Jobs | Runs | Jobs/s, median (range) | Claim p50 ms | Claim p99 ms | Jobs per claim | Enqueue jobs/s |
| --- | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
|  | 1 | 1 | off | 20,000 | 3 | 1,477 (1,461 to 1,493) | 0.59 | 1.70 | 1.0 | 9,394 (7,694 to 9,956) |
|  | 1 | 1 | on | 20,000 | 3 | 1,532 (1,284 to 1,627) | 0.58 | 1.46 | 1.0 | 5,429 (5,358 to 5,505) |
|  | 1 | 10 | off | 20,000 | 3 | 2,294 (2,094 to 2,335) | 0.96 | 3.25 | 2.7 | 9,294 (9,287 to 9,940) |
|  | 1 | 10 | on | 20,000 | 3 | 2,527 (2,276 to 2,555) | 0.95 | 2.06 | 2.7 | 6,121 (5,883 to 6,362) |
|  | 4 | 1 | off | 20,000 | 3 | 2,329 (2,263 to 2,368) | 1.59 | 4.35 | 1.0 | 9,177 (8,967 to 9,266) |
|  | 4 | 1 | on | 20,000 | 3 | 2,204 (1,927 to 2,303) | 1.68 | 4.46 | 1.0 | 5,505 (5,007 to 5,595) |
|  | 4 | 10 | off | 20,000 | 3 | 3,170 (2,988 to 3,215) | 3.02 | 9.37 | 2.9 | 7,855 (7,774 to 8,127) |
|  | 4 | 10 | on | 20,000 | 3 | 3,015 (2,510 to 3,129) | 3.09 | 10.2 | 2.9 | 5,041 (4,821 to 5,105) |
|  | 16 | 1 | off | 20,000 | 3 | 2,208 (1,880 to 2,502) | 5.58 | 33.5 | 1.0 | 7,809 (7,736 to 7,945) |
|  | 16 | 1 | on | 20,000 | 3 | 2,043 (1,790 to 2,449) | 6.08 | 30.0 | 1.0 | 4,417 (4,069 to 4,578) |
|  | 16 | 10 | off | 20,000 | 3 | 1,776 (1,335 to 2,026) | 16.5 | 135 | 3.4 | 7,198 (6,656 to 7,586) |
|  | 16 | 10 | on | 20,000 | 3 | 2,892 (2,181 to 2,992) | 13.5 | 68.1 | 3.5 | 4,863 (3,912 to 4,865) |
|  | 32 | 1 | off | 20,000 | 3 | 1,551 (1,458 to 1,978) | 14.2 | 101 | 1.0 | 5,738 (5,555 to 6,695) |
|  | 32 | 1 | on | 20,000 | 3 | 1,676 (1,394 to 1,815) | 14.0 | 94.7 | 1.0 | 3,035 (2,549 to 4,067) |
|  | 32 | 10 | off | 20,000 | 3 | 1,185 (994 to 1,342) | 53.1 | 519 | 3.5 | 7,463 (6,485 to 8,385) |
|  | 32 | 10 | on | 20,000 | 3 | 1,658 (1,559 to 2,428) | 42.5 | 242 | 3.5 | 5,129 (4,768 to 6,032) |

- **The best setup is 4 workers with batch 10**: 3,170 jobs/s without notifications and 3,015
  with.
- **One worker** reached 1,477 jobs/s taking one job per claim and 2,294 taking up to ten.
- **16 workers were no better than 4.** Four other measurements of 16 workers with batch 10 on
  this page gave 2,627 to 3,118 jobs/s.
- **32 workers were slower than one worker with batch 10**: 1,185 to 1,676 jobs/s.
- **Runs of one setup vary more as workers are added.** With 4 workers the three runs are within
  about 10% of each other, apart from one slow run of each notify-on setup. With 16 and 32
  workers the highest run is up to 56% above the lowest.

**One row is low, and the setup is not why.** "16 workers, batch 10, notify off" reads 1,776
jobs/s. The same setup measured 3,118 (3,045 to 3,191) forty minutes later in the
[shape table](#the-same-handlers-in-fewer-workers) and 2,991 (2,807 to 3,408) in the
[interleaved table](#does-notify-matter-in-a-drain). The row is reported as measured. Something
else on the laptop was probably busy during those three runs, which followed each other within
45 seconds.

What the same runs cost:

| Setup | Workers | Batch | Notify | PostgreSQL CPUs in use | Throttled s per s | Benchmark CPUs in use | WAL bytes per job | Most common session states |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | --- |
|  | 1 | 1 | off | 0.85 | 0.00 | 0.38 | 1285 | in a transaction, waiting for the client 53%, running on a CPU 18%, IO:WalSync 17%, Client:ClientRead 5% |
|  | 1 | 1 | on | 0.86 | 0.00 | 0.40 | 1284 | in a transaction, waiting for the client 53%, running on a CPU 19%, IO:WalSync 16%, Client:ClientRead 7% |
|  | 1 | 10 | off | 1.36 | 0.00 | 0.50 | 1248 | in a transaction, waiting for the client 60%, LWLock:WALWrite 14%, running on a CPU 12%, IO:WalSync 9% |
|  | 1 | 10 | on | 1.36 | 0.00 | 0.53 | 1249 | in a transaction, waiting for the client 61%, running on a CPU 13%, LWLock:WALWrite 11%, IO:WalSync 9% |
|  | 4 | 1 | off | 2.54 | 0.00 | 0.54 | 1320 | in a transaction, waiting for the client 49%, LWLock:WALWrite 19%, running on a CPU 16%, IO:WalSync 7% |
|  | 4 | 1 | on | 2.49 | 0.00 | 0.55 | 1280 | in a transaction, waiting for the client 50%, LWLock:WALWrite 19%, running on a CPU 16%, IO:WalSync 7% |
|  | 4 | 10 | off | 3.18 | 0.00 | 0.67 | 1232 | in a transaction, waiting for the client 59%, LWLock:WALWrite 18%, running on a CPU 10%, Client:ClientRead 5% |
|  | 4 | 10 | on | 3.17 | 0.00 | 0.63 | 1235 | in a transaction, waiting for the client 57%, LWLock:WALWrite 18%, running on a CPU 11%, Client:ClientRead 5% |
|  | 16 | 1 | off | 3.73 | 0.12 | 0.57 | 1296 | in a transaction, waiting for the client 38%, LWLock:WALWrite 26%, running on a CPU 9%, LWLock:BufferContent 7% |
|  | 16 | 1 | on | 3.70 | 0.13 | 0.54 | 1339 | in a transaction, waiting for the client 38%, LWLock:WALWrite 27%, running on a CPU 8%, Lock:transactionid 7% |
|  | 16 | 10 | off | 3.69 | 0.27 | 0.43 | 1358 | in a transaction, waiting for the client 41%, LWLock:WALWrite 19%, Lock:transactionid 11%, LWLock:BufferContent 10% |
|  | 16 | 10 | on | 3.83 | 0.20 | 0.59 | 1304 | in a transaction, waiting for the client 36%, LWLock:WALWrite 18%, Lock:transactionid 13%, LWLock:BufferContent 12% |
|  | 32 | 1 | off | 3.86 | 0.31 | 0.44 | 1343 | in a transaction, waiting for the client 31%, LWLock:WALWrite 26%, LWLock:BufferContent 13%, Lock:transactionid 11% |
|  | 32 | 1 | on | 3.82 | 0.33 | 0.45 | 1346 | in a transaction, waiting for the client 30%, LWLock:WALWrite 24%, LWLock:BufferContent 14%, Lock:transactionid 12% |
|  | 32 | 10 | off | 3.93 | 0.93 | 0.34 | 1388 | in a transaction, waiting for the client 26%, Lock:transactionid 24%, LWLock:WALWrite 14%, LWLock:BufferContent 14% |
|  | 32 | 10 | on | 3.93 | 0.59 | 0.40 | 1397 | in a transaction, waiting for the client 28%, Lock:transactionid 21%, LWLock:WALWrite 17%, LWLock:BufferContent 14% |

### Does notify matter in a drain?

It should not. In a drain every job is enqueued before the workers start, so no worker ever
hears a notification. But the matrix shows notify-on ahead at 16 and 32 workers with batch 10.
The matrix ran all three notify-off runs of a setup and then all three notify-on runs, so
anything that changed on the laptop in between would look like an effect of notify. This table
runs off and on by turns, five times each. Results:
[`interleave.jsonl`](bench/interleave.jsonl).

| Setup | Workers | Batch | Notify | Jobs | Runs | Jobs/s, median (range) | Claim p50 ms | Claim p99 ms | Jobs per claim | Enqueue jobs/s |
| --- | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
|  | 16 | 10 | off | 20,000 | 5 | 2,991 (2,807 to 3,408) | 12.1 | 60.6 | 3.4 | 8,163 (6,806 to 9,399) |
|  | 16 | 10 | on | 20,000 | 5 | 2,627 (2,275 to 3,144) | 13.3 | 75.6 | 3.4 | 5,729 (4,389 to 5,963) |
|  | 32 | 10 | off | 20,000 | 5 | 1,647 (1,482 to 1,953) | 39.5 | 258 | 3.5 | 8,709 (6,960 to 9,295) |
|  | 32 | 10 | on | 20,000 | 5 | 1,710 (1,096 to 1,989) | 36.9 | 255 | 3.5 | 4,735 (3,865 to 6,127) |

The ranges overlap in both pairs, and the two medians differ in opposite directions. Notify does
not change how fast a backlog drains. What notify does change in a drain is the
**enqueue** before it: over the matrix's 48 runs the median enqueue rate was 7,832 jobs/s
without notifications and 5,024 with.

### The same handlers in fewer workers

160 handlers, arranged as 4 workers with 40 each, 8 with 20, or 16 with 10. Only the number of
claim loops and connection pools changes. Results: [`shape.jsonl`](bench/shape.jsonl).

| Setup | Workers | Batch | Notify | Jobs | Runs | Jobs/s, median (range) | Claim p50 ms | Claim p99 ms | Jobs per claim | Enqueue jobs/s |
| --- | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
|  | 4 | 10 | off | 20,000 | 3 | 3,176 (3,012 to 3,535) | 9.48 | 55.1 | 9.8 | 8,511 (7,257 to 8,982) |
|  | 8 | 10 | off | 20,000 | 3 | 3,414 (3,192 to 3,486) | 11.7 | 49.8 | 6.4 | 8,844 (8,827 to 9,103) |
|  | 16 | 10 | off | 20,000 | 3 | 3,118 (3,045 to 3,191) | 12.4 | 58.6 | 3.5 | 9,079 (8,630 to 9,205) |

| Setup | Workers | Batch | Notify | PostgreSQL CPUs in use | Throttled s per s | Benchmark CPUs in use | WAL bytes per job | Most common session states |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | --- |
|  | 4 | 10 | off | 3.68 | 0.14 | 0.51 | 1275 | in a transaction, waiting for the client 51%, LWLock:WALWrite 18%, LWLock:BufferContent 8%, running on a CPU 6% |
|  | 8 | 10 | off | 3.78 | 0.12 | 0.53 | 1288 | in a transaction, waiting for the client 45%, LWLock:WALWrite 17%, LWLock:BufferContent 11%, Lock:transactionid 8% |
|  | 16 | 10 | off | 3.84 | 0.12 | 0.54 | 1310 | in a transaction, waiting for the client 38%, LWLock:WALWrite 16%, Lock:transactionid 15%, LWLock:BufferContent 12% |

Throughput is the same within the ranges. Fewer workers take more jobs per claim (9.8 against
3.5) and wait less for row locks: `Lock:transactionid` is 15% of the samples with 16 workers, 8%
with 8, and below the four most common states with 4. PostgreSQL used 3.68 to 3.84 of its 4 CPUs
in all three, so the CPU limit decides the result and the arrangement of workers does not.

## Start latency: jobs arriving for idle workers

4 workers, 10 handlers each. Jobs arrive at a fixed rate that the workers can keep up with:
3,000 jobs at 100 a second, and 10,000 jobs at 1,000 a second. Results:
[`latency.jsonl`](bench/latency.jsonl).

| Setup | Workers | Batch | Notify | Offered jobs/s | Jobs | Runs | Start p50 ms, median (range) | Start p95 ms | Start p99 ms | Jobs/s end to end | Enqueue jobs/s |
| --- | ---: | ---: | --- | ---: | ---: | ---: | --- | --- | --- | --- | --- |
|  | 4 | 10 | off | 100 | 3,000 | 3 | 509 (452 to 527) | 949 (942 to 951) | 994 (993 to 994) | 98 (97 to 98) | 100 (100 to 100) |
|  | 4 | 10 | off | 1,000 | 10,000 | 3 | 493 (464 to 643) | 994 (978 to 1,242) | 1,128 (1,110 to 1,288) | 949 (911 to 964) | 1,000 (998 to 1,000) |
|  | 4 | 10 | on | 100 | 3,000 | 3 | 0.84 (0.77 to 0.90) | 3.72 (1.52 to 6.17) | 33.3 (5.11 to 33.8) | 100 (100 to 100) | 100 (100 to 100) |
|  | 4 | 10 | on | 1,000 | 10,000 | 3 | 0.97 (0.78 to 4.50) | 7.28 (3.46 to 12.1) | 12.7 (6.71 to 24.0) | 1,000 (999 to 1,000) | 1,000 (1,000 to 1,000) |

- **Without notifications, a job waits for the next poll.** Workers poll once a second, so the
  median wait is about half a second and the p99 about one second.
- **With notifications, the median wait is under 1 ms.** The p99 was 5 to 34 ms at 100 jobs/s
  and 7 to 24 ms at 1,000 jobs/s. The longest single wait in each run was 47 to 242 ms.
- **Every notification wakes every idle worker.** At 100 jobs/s the 4 workers made about 8,900
  claims that found nothing, for 3,000 jobs: one job, four workers woken, three claims wasted.
- **The offered rate was met on average, not at every instant.** The worst any single enqueue
  ran behind its schedule was 8 ms to 1.6 s by run. Start latency counts from the real insert,
  so a late enqueue does not distort it.

| Setup | Workers | Batch | Notify | Offered jobs/s | PostgreSQL CPUs in use | Throttled s per s | Benchmark CPUs in use | WAL bytes per job | Most common session states |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |
|  | 4 | 10 | off | 100 | 0.37 | 0.01 | 0.07 | 1746 | in a transaction, waiting for the client 47%, LWLock:WALWrite 21%, running on a CPU 17%, IO:WalSync 7% |
|  | 4 | 10 | off | 1,000 | 1.53 | 0.01 | 0.27 | 1731 | in a transaction, waiting for the client 46%, LWLock:WALWrite 27%, running on a CPU 12%, IO:WalSync 4% |
|  | 4 | 10 | on | 100 | 0.22 | 0.00 | 0.13 | 1673 | running on a CPU 45%, in a transaction, waiting for the client 17%, IO:WalSync 15%, Lock:object 9% |
|  | 4 | 10 | on | 1,000 | 1.64 | 0.00 | 0.51 | 1696 | in a transaction, waiting for the client 31%, Lock:object 21%, LWLock:WALWrite 15%, running on a CPU 14% |

## Enqueuing as fast as possible while workers run

20,000 jobs enqueued from 8 connections with no pacing, while the workers run. Results:
[`flow.jsonl`](bench/flow.jsonl).

| Setup | Workers | Batch | Notify | Offered jobs/s | Jobs | Runs | Start p50 ms, median (range) | Start p95 ms | Start p99 ms | Jobs/s end to end | Enqueue jobs/s |
| --- | ---: | ---: | --- | ---: | ---: | ---: | --- | --- | --- | --- | --- |
|  | 4 | 10 | off | unpaced | 20,000 | 3 | 2,820 (2,635 to 3,022) | 3,355 (3,144 to 3,436) | 3,451 (3,158 to 3,495) | 2,499 (2,240 to 2,735) | 3,873 (3,216 to 4,426) |
|  | 4 | 10 | on | unpaced | 20,000 | 3 | 5.25 (5.15 to 5.27) | 8.87 (8.41 to 9.25) | 14.5 (13.5 to 15.6) | 1,336 (1,303 to 1,367) | 1,336 (1,303 to 1,367) |
|  | 16 | 10 | off | unpaced | 20,000 | 3 | 1,508 (924 to 2,332) | 2,961 (2,739 to 3,971) | 3,177 (2,895 to 4,194) | 2,284 (2,107 to 2,641) | 2,609 (2,155 to 2,655) |
|  | 16 | 10 | on | unpaced | 20,000 | 3 | 8.38 (8.25 to 8.45) | 13.3 (13.0 to 13.5) | 18.5 (18.3 to 22.5) | 822 (820 to 831) | 822 (821 to 831) |

- **Without notifications**, enqueue outruns the workers (3,873 against 2,499 jobs/s with 4
  workers), a backlog builds, and the start latency of 1.5 to 2.8 s is time spent in it.
- **With notifications, enqueue drops to about a third**: 1,336 jobs/s with 4 workers and 822
  with 16. The workers now keep up, so jobs start within 5 to 8 ms, and the whole pipeline moves
  at the enqueue rate.

Two things slow the enqueue, and both are visible:

- **Every commit that notifies takes one lock shared by the whole database.** `Lock:object` is
  the most common state in the table below, at 38 to 41%. A sample of `pg_locks` during such a
  run found 112 of 117 waiting sessions on an `AccessExclusiveLock` on `pg_database`, object 0,
  and every one was running the enqueue statement ([output](bench/lock-waits.txt)).
- **Every notification wakes every idle worker.** With 16 workers, 20,000 jobs caused about
  223,000 claims that found nothing: 11 for each job. With 4 workers it was about 30,000, or 1.5
  for each job. Those claims compete with the enqueue for PostgreSQL's CPUs.

| Setup | Workers | Batch | Notify | Offered jobs/s | PostgreSQL CPUs in use | Throttled s per s | Benchmark CPUs in use | WAL bytes per job | Most common session states |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |
|  | 4 | 10 | off | unpaced | 3.44 | 0.01 | 0.52 | 1717 | in a transaction, waiting for the client 46%, LWLock:WALWrite 28%, running on a CPU 12%, Client:ClientRead 4% |
|  | 4 | 10 | on | unpaced | 2.56 | 0.00 | 0.51 | 1697 | Lock:object 41%, in a transaction, waiting for the client 24%, LWLock:WALWrite 12%, running on a CPU 11% |
|  | 16 | 10 | off | unpaced | 3.45 | 0.17 | 0.51 | 1798 | in a transaction, waiting for the client 33%, LWLock:WALWrite 21%, Lock:transactionid 13%, LWLock:BufferContent 11% |
|  | 16 | 10 | on | unpaced | 3.21 | 0.00 | 0.66 | 1736 | Lock:object 38%, in a transaction, waiting for the client 20%, LWLock:WALWrite 12%, Client:ClientRead 12% |

## Commits that do not wait for the disk

The same drain with `synchronous_commit` on and off for the benchmark's sessions. With it off, a
commit returns before its WAL is on disk, so a crash can lose the last commits. It is not a
setting for a job queue. It is here to show how much of the time is the wait for the disk.
Notify is on. Results: [`commit.jsonl`](bench/commit.jsonl).

| Setup | Workers | Batch | Notify | Jobs | Runs | Jobs/s, median (range) | Claim p50 ms | Claim p99 ms | Jobs per claim | Enqueue jobs/s |
| --- | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| synchronous_commit=on | 4 | 10 | on | 20,000 | 3 | 3,262 (3,149 to 3,524) | 2.78 | 10.5 | 2.9 | 5,729 (5,231 to 5,767) |
| synchronous_commit=off | 4 | 10 | on | 20,000 | 3 | 3,601 (3,091 to 3,862) | 1.97 | 9.80 | 2.5 | 12,180 (11,400 to 12,296) |
| synchronous_commit=on | 16 | 10 | on | 20,000 | 3 | 3,024 (2,725 to 3,049) | 12.9 | 60.4 | 3.4 | 4,209 (4,192 to 5,107) |
| synchronous_commit=off | 16 | 10 | on | 20,000 | 3 | 3,243 (3,123 to 3,375) | 7.87 | 70.2 | 3.0 | 11,115 (11,113 to 11,506) |

- **Draining gains 10% with 4 workers and 7% with 16**, and at 4 workers the ranges overlap. The
  wait for the disk is not what limits draining here.
- **Enqueue more than doubles**: 5,729 to 12,180 jobs/s and 4,209 to 11,115. An enqueue is one
  small insert and one commit, so the commit is most of it.

| Setup | Workers | Batch | Notify | PostgreSQL CPUs in use | Throttled s per s | Benchmark CPUs in use | WAL bytes per job | Most common session states |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | --- |
| synchronous_commit=on | 4 | 10 | on | 3.14 | 0.00 | 0.56 | 1236 | in a transaction, waiting for the client 59%, LWLock:WALWrite 18%, running on a CPU 10%, Client:ClientRead 5% |
| synchronous_commit=off | 4 | 10 | on | 3.45 | 0.00 | 0.63 | 1258 | in a transaction, waiting for the client 76%, running on a CPU 13%, Client:ClientRead 5%, LWLock:BufferContent 3% |
| synchronous_commit=on | 16 | 10 | on | 3.82 | 0.20 | 0.59 | 1312 | in a transaction, waiting for the client 38%, LWLock:WALWrite 18%, Lock:transactionid 14%, LWLock:BufferContent 11% |
| synchronous_commit=off | 16 | 10 | on | 3.89 | 0.28 | 0.64 | 1416 | in a transaction, waiting for the client 46%, Lock:transactionid 21%, LWLock:BufferContent 15%, running on a CPU 6% |

## Handlers that take 20 ms

The same drain, with a handler that sleeps for 20 ms. If the queue cost nothing, N handlers
would finish N ÷ 0.020 jobs a second. Results: [`work.jsonl`](bench/work.jsonl).

| Setup | Workers | Batch | Notify | Jobs | Runs | Jobs/s, median (range) | Claim p50 ms | Claim p99 ms | Jobs per claim | Enqueue jobs/s |
| --- | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 20 ms handler | 4 | 10 | on | 20,000 | 3 | 1,381 (1,201 to 1,489) | 1.02 | 8.15 | 1.9 | 4,268 (4,185 to 4,907) |
| 20 ms handler | 16 | 10 | on | 20,000 | 3 | 2,734 (2,389 to 2,841) | 4.45 | 41.4 | 2.8 | 5,240 (4,895 to 5,618) |

- **40 handlers** could finish 2,000 jobs/s and finished 1,381, or 69%. Each job held its
  handler slot for 29 ms: 20 ms of work and 9 ms of claiming and completing.
- **160 handlers** could finish 8,000 jobs/s and finished 2,734. That is close to what 16
  workers drain when the handlers do nothing, so here the queue is the limit and not the work.

| Setup | Workers | Batch | Notify | PostgreSQL CPUs in use | Throttled s per s | Benchmark CPUs in use | WAL bytes per job | Most common session states |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | --- |
| 20 ms handler | 4 | 10 | on | 1.14 | 0.01 | 0.31 | 1304 | in a transaction, waiting for the client 63%, LWLock:WALWrite 17%, running on a CPU 9%, Client:ClientRead 5% |
| 20 ms handler | 16 | 10 | on | 3.20 | 0.15 | 0.51 | 1260 | in a transaction, waiting for the client 45%, LWLock:BufferContent 18%, LWLock:WALWrite 15%, LWLock:WALInsert 10% |

## Chaos: killing worker processes

Each run enqueues 50,000 jobs whose handler sleeps for a time picked between 50 and 200 ms, then
starts 4 worker **processes** with 16 handlers each. Every 5 to 10 s the controller picks one at
random, kills it with `SIGKILL`, and starts a new process in its place. A seed fixes the job
durations and the kill schedule. Results: [`chaos.jsonl`](bench/chaos.jsonl).

**How a run is judged.** The handler writes a row to a table of its own, `bench_executions`,
each time it starts a job. The controller writes each kill to `bench_kills`, with PostgreSQL's
time before the signal and after the process is gone. The run fails unless:

- every job is `succeeded`, and its handler ran at least once;
- every attempt that did not succeed is one a kill cut short: the queue closed it as
  `lease_expired`, its worker was killed, it began before that kill was confirmed, and it was
  closed after that kill began;
- no job ran more often than once plus the number of its attempts that kills cut short;
- every run the handler recorded matches an attempt the queue recorded, on the same worker.

| Run | Seed | Jobs | Kills | Attempts cut short by a kill | Jobs that ran more than once | Most runs of one job | Jobs lost | Attempts no kill explains | Runs no kill explains | Back in queue after kill, p50 / max s | Running again after kill, p50 / p99 / max s | Seconds | Jobs/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: |
| 1 | 1 | 50,000 | 14 | 223 | 207 | 3 | 0 | 0 | 0 | 2.06 / 2.17 | 40.95 / 94.15 / 94.16 | 105.4 | 474 |
| 2 | 2 | 50,000 | 13 | 208 | 207 | 2 | 0 | 0 | 0 | 2.05 / 2.10 | 52.95 / 95.38 / 95.38 | 101.9 | 491 |
| 3 | 3 | 50,000 | 14 | 223 | 222 | 2 | 0 | 0 | 0 | 2.05 / 2.36 | 45.11 / 97.66 / 97.66 | 105.8 | 473 |
| 4 | 4 | 50,000 | 14 | 223 | 221 | 2 | 0 | 0 | 0 | 2.06 / 2.16 | 51.10 / 96.78 / 96.79 | 102.8 | 486 |
| 5 | 5 | 50,000 | 11 | 174 | 173 | 2 | 0 | 0 | 0 | 2.05 / 2.10 | 51.16 / 91.95 / 91.95 | 101.0 | 495 |
| 6 | 6 | 50,000 | 12 | 189 | 188 | 2 | 0 | 0 | 0 | 2.04 / 2.10 | 51.20 / 94.46 / 94.47 | 102.3 | 489 |
| 7 | 7 | 50,000 | 14 | 223 | 220 | 2 | 0 | 0 | 0 | 2.04 / 2.21 | 54.73 / 96.60 / 96.60 | 105.8 | 473 |
| 8 | 8 | 50,000 | 13 | 207 | 206 | 2 | 0 | 0 | 0 | 2.05 / 2.10 | 52.92 / 93.93 / 93.94 | 103.2 | 485 |
| 9 | 9 | 50,000 | 14 | 221 | 219 | 2 | 0 | 0 | 0 | 2.06 / 2.30 | 51.98 / 97.03 / 97.03 | 105.2 | 475 |
| 10 | 10 | 50,000 | 13 | 194 | 175 | 3 | 0 | 0 | 0 | 2.00 / 2.37 | 52.80 / 98.19 / 98.19 | 107.6 | 465 |
| **All** | | 500,000 | 132 | 2085 | 2038 | | 0 | 0 | 0 | | | | |

- **No job was lost.** All 500,000 succeeded.
- **132 kills cut 2,085 attempts short, and 2,038 jobs ran more than once.** No job ran more
  than 3 times. The two counts differ because a job can be cut short twice, and because a worker
  can be killed after it claimed a job and before the handler started.
- **Nothing is unexplained.** No attempt failed for any reason but a kill, and no job ran more
  often than its kills account for.
- **A killed worker's jobs were back in the queue after the lease**: 2.00 to 2.06 s at the
  median, 2.37 s at worst. The lease is 2 s, these handlers finish before their first heartbeat,
  so a job's lease ends 2 s after it was claimed, and workers look for expired leases every
  0.5 s.
- **Throughput under kills was 465 to 495 jobs/s.** 64 handlers on jobs averaging 125 ms could
  finish 512.

**Running again took far longer than the lease, and that is the queue's ordering.** The table's
second recovery column is 41 to 55 s at the median. Recovery puts a job back with its due time
set to now ([`lease.go`](../internal/store/lease.go)), and claims take the job that has been due
longest. So a recovered job goes behind everything already waiting. With a backlog that takes
100 s to drain, that is a long wait. It is a choice with two sides: a job that kills its worker
every time cannot push to the front and take down worker after worker, but a job that was
unlucky once loses its place.

**With handler slots to spare, a recovered job runs again at once.** These runs have 48 jobs of
2 to 4 s for the same 64 handlers, and a kill every 1 to 2 s, so nothing is waiting ahead of a
recovered job. Results: [`spare.jsonl`](bench/spare.jsonl).

| Run | Seed | Jobs | Kills | Attempts cut short by a kill | Jobs that ran more than once | Most runs of one job | Jobs lost | Attempts no kill explains | Runs no kill explains | Back in queue after kill, p50 / max s | Running again after kill, p50 / p99 / max s | Seconds | Jobs/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: |
| 1 | 101 | 48 | 12 | 40 | 22 | 4 | 0 | 0 | 0 | 1.79 / 2.10 | 1.80 / 2.10 / 2.10 | 17.0 | 3 |
| 2 | 102 | 48 | 11 | 62 | 16 | 5 | 0 | 0 | 0 | 1.92 / 2.02 | 1.92 / 2.03 / 2.03 | 15.6 | 3 |
| 3 | 103 | 48 | 10 | 37 | 30 | 4 | 0 | 0 | 0 | 1.92 / 2.06 | 1.93 / 2.07 / 2.07 | 15.8 | 3 |
| 4 | 104 | 48 | 4 | 16 | 16 | 2 | 0 | 0 | 0 | 1.61 / 1.61 | 1.62 / 1.62 / 1.62 | 7.5 | 6 |
| 5 | 105 | 48 | 7 | 47 | 16 | 4 | 0 | 0 | 0 | 1.58 / 2.02 | 1.58 / 2.04 / 2.04 | 10.9 | 4 |
| 6 | 106 | 48 | 4 | 16 | 16 | 2 | 0 | 0 | 0 | 1.88 / 1.88 | 1.88 / 1.88 / 1.88 | 7.5 | 6 |
| 7 | 107 | 48 | 10 | 18 | 16 | 4 | 0 | 0 | 0 | 1.49 / 1.60 | 1.49 / 1.59 / 1.60 | 14.9 | 3 |
| 8 | 108 | 48 | 6 | 22 | 19 | 3 | 0 | 0 | 0 | 1.58 / 1.88 | 1.58 / 1.88 / 1.88 | 9.9 | 5 |
| 9 | 109 | 48 | 13 | 48 | 24 | 5 | 0 | 0 | 0 | 1.61 / 2.01 | 1.62 / 2.03 / 2.03 | 18.8 | 3 |
| 10 | 110 | 48 | 17 | 34 | 14 | 6 | 0 | 0 | 0 | 1.87 / 2.19 | 1.88 / 2.20 / 2.20 | 24.9 | 2 |
| **All** | | 480 | 94 | 340 | 189 | | 0 | 0 | 0 | | | | |

- 94 kills cut 340 attempts short. All 480 jobs succeeded, one of them on its sixth run.
- Jobs were running again 1.49 to 1.93 s after the kill at the median and 2.20 s at worst. In
  each run that median is 3 to 9 ms after the median time to be back in the queue.
- The time is below the 2 s lease because these handlers run long enough to send heartbeats. A
  heartbeat goes out every third of a lease, so when a worker dies its jobs have between 1.33 and
  2 s of lease left.

## Does the check catch bugs?

A check that always passes proves nothing. Five bugs were planted, one at a time, and the
benchmark run on each. All five runs failed. The unchanged code passed the same three
commands. Full output: [`injected-bugs.txt`](bench/injected-bugs.txt).

| Planted bug | What the benchmark reported |
| --- | --- |
| The worker runs every handler twice | `2000 jobs ran more than once, and no worker was killed`. The queue's own rows looked perfect: 2,000 succeeded, 2,000 attempts. Only the handler's count showed it |
| The worker skips the handler for one job in 16 and still completes it | `143 jobs never ran`. Again the queue's rows showed 2,000 succeeded |
| `Complete` reports success without writing it, for one job in 16 | `131 jobs ran more than once`, `131 jobs did not end as succeeded`, `the queue recorded 2262 attempts for 2000 jobs` |
| Lease recovery does nothing (chaos run) | `the chaos run did not finish in time: 0 jobs queued and 7 running` |
| The worker never sends a heartbeat, with handlers longer than the lease (chaos run, no kills) | `64 jobs were lost`, `640 attempts did not succeed and no kill explains them` |

The second bug first showed a fault in the benchmark itself. It waited for every handler to
report back, so a queue that finished a job without running it made the run wait out its
10-minute timeout. A run now also ends when PostgreSQL has nothing queued or running, and the
check reports the missing runs. A run that fails its check also ends the command at once, where
before it was tried again. Both changes are in the commit after `9842d1b`. Neither alters a run
in which handlers keep finishing and the check passes, which is every measured run on this
page.

## Where the time goes

### 1. One worker is limited by its claim loop

A worker has one claim loop. With batch 1 it brings in one job per round trip to PostgreSQL. A
claim took 0.59 ms at the median, which caps one loop near 1,700 jobs/s, and the worker measured
1,477. PostgreSQL was using 0.85 of its 4 CPUs. Taking up to 10 jobs per claim raised that worker
to 2,294 jobs/s.

### 2. A job costs six statements, and the session waits between them

A claim is one statement. Completing a job is five, each its own round trip
([`finalize.go`](../internal/store/finalize.go)): `BEGIN`, lock the job row, update the job,
close the attempt, `COMMIT`. Between two of them the session holds its transaction open and waits
for the benchmark to send the next.

That wait is the most common state in every drain on this page: 49 to 61% of the busy-session
samples with 1 and 4 workers. With `synchronous_commit` off, which removes the wait for the
disk, it is 76%. This is the cost of where the transaction's steps are decided, in the worker
and not in the database.

### 3. PostgreSQL's 4 CPUs fill up

| Workers | Batch | PostgreSQL CPUs in use (notify off, on) | Throttled s per s (off, on) |
| ---: | ---: | --- | --- |
| 1 | 10 | 1.36, 1.36 | 0.00, 0.00 |
| 4 | 10 | 3.18, 3.17 | 0.00, 0.00 |
| 16 | 10 | 3.69, 3.83 | 0.27, 0.20 |
| 32 | 10 | 3.93, 3.93 | 0.93, 0.59 |

At 4 workers PostgreSQL is using 3.2 of its 4 CPUs. From 16 workers on it is using 3.7 to 3.9,
and the kernel is holding it back at the limit. The benchmark process used between 0.34 and 0.67
of a CPU throughout, so the client is not what limits these runs.

Each job also costs PostgreSQL more CPU as workers are added:

| Workers | PostgreSQL CPU per job, batch 1 (notify off, on) | Batch 10 (off, on) |
| ---: | --- | --- |
| 1 | 0.58 ms, 0.56 ms | 0.59 ms, 0.54 ms |
| 4 | 1.07 ms, 1.12 ms | 1.02 ms, 1.04 ms |
| 16 | 1.72 ms, 1.82 ms | 2.06 ms, 1.33 ms |
| 32 | 2.50 ms, 2.29 ms | 3.34 ms, 2.34 ms |

These are medians over three runs of `load.server_cpu_seconds` divided by `jobs` in
[`matrix.jsonl`](bench/matrix.jsonl). A job costs about
half a millisecond of CPU when one worker has PostgreSQL to itself, twice that with 4 workers,
and four to six times that with 32. With the CPUs full, a higher cost per job is a lower
throughput. That is why 32 workers are slower than one.

### 4. Completions wait behind other workers' claims

`Lock:transactionid` means a session is waiting for another transaction to end. It is absent
from the four most common states with 1 and 4 workers, and it is 11 to 13% of the samples with
16 workers and batch 10, and 21 to 24% with 32.

Sampling which statement waits and which holds the lock shows one pattern
([output](bench/lock-waits.txt)):

| Workers | Lock waits sampled | A completion's row lock, waiting for a claim |
| ---: | ---: | ---: |
| 16 | 255 | 244 (96%) |
| 32 | 837 | 792 (95%) |

The claim uses `FOR UPDATE SKIP LOCKED`, so how can it hold a row another worker owns? A claim
reads the queue as it was when its statement began. If another worker claims a row after that
and commits before this claim reaches it, `SKIP LOCKED` does not skip the row, because nothing
holds it any more. PostgreSQL locks the row's newest version, checks the conditions again, finds
the job running, and leaves it out of the result. The lock stays until the claim's transaction
ends. Until then the worker that owns the job cannot lock the row to complete it.

[`TestAClaimThatLosesARowKeepsItLockedUntilItCommits`](../tests/integration/bench_test.go)
reproduces this step by step: a claim that lost the row returns no jobs, a second transaction
cannot lock the row, `Complete` waits, and it succeeds once the losing claim commits. No job is
ever given to two workers. The cost is time.

It feeds on itself. A claim that takes longer is more likely to be overtaken, and holds the
rows it lost for longer. Claims took 3 ms at the median with 4 workers and batch 10, and 43 to 53
ms with 32.

### 5. The disk is not the limit for draining here, and it is for enqueuing

Turning off the wait for the disk raised drain throughput by 7 to 10% and enqueue throughput by
2.1 to 2.6 times. A job writes 1,232 to 1,397 bytes of WAL to be claimed and completed, and
about 1,700 with its insert. One sync on this disk takes 74 microseconds. On a disk where it
takes longer, the wait would be a larger share of both.

### What batching changes

| Workers | Batch 1, jobs/s | Batch 10, jobs/s | Change | Jobs per claim |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1,477 | 2,294 | +55% | 2.7 |
| 4 | 2,329 | 3,170 | +36% | 2.9 |
| 32 | 1,551 | 1,185 | -24% | 3.5 |

Notify off, from the matrix. The 16-worker pair is left out because its batch 10 row is the low
one discussed above.

- **Where the claim loop is the limit, batching helps**, because one round trip brings in
  several jobs.
- **A claim rarely fills its batch.** A worker claims as soon as one handler is free and takes as
  many jobs as it has free handlers at that moment. With handlers that return at once, that is
  about 3. Batching saves round trips on the claim only. Each job still takes five statements to
  complete.
- **Where PostgreSQL's CPUs are the limit, batching does not help.** With 32 workers a larger
  claim is slower (53 ms against 14 ms at the median) and holds more rows.

### What NOTIFY changes

| | Polling every second | LISTEN/NOTIFY |
| --- | --- | --- |
| Wait for an idle worker, 100 jobs/s (p50, p99) | 509 ms, 994 ms | 0.84 ms, 33 ms |
| Wait for an idle worker, 1,000 jobs/s (p50, p99) | 493 ms, 1,128 ms | 0.97 ms, 12.7 ms |
| Enqueue with no workers running | 7,832 jobs/s | 5,024 jobs/s |
| Enqueue while 4 workers run | 3,873 jobs/s | 1,336 jobs/s |
| Enqueue while 16 workers run | 2,609 jobs/s | 822 jobs/s |
| Claims that found nothing, 16 workers, 20,000 jobs | 13 to 28 | about 223,000 |
| Draining a backlog | no difference | no difference |

NOTIFY buys a start within a millisecond in place of a wait for the next poll. It costs enqueue
throughput, because every notifying commit takes a database-wide lock and every notification
wakes every idle worker. For a queue that is mostly idle the trade is a good one. For a queue
that takes thousands of enqueues a second it is not, and that queue has no need of it: its
workers are never idle.

## What these runs do not show

- **One laptop.** The client and PostgreSQL share its cores, other programs were running, and
  one matrix row came out at about 60% of what the same setup measured twice afterwards. Rows
  with 16 and 32 workers vary by up to 56% between runs of one setup.
- **A fast disk sync that may not be a durable one.** See the setup notes above.
- **Short runs.** A drain of 20,000 jobs lasts 6 to 20 s. Whether a checkpoint falls inside a run
  is chance.
- **An empty table each time.** Every run starts in a new schema. A queue that has been running
  for weeks holds finished rows, and this page says nothing about claiming from a table like
  that.
- **One queue, small payloads, one priority.**
- **Kills of workers only.** The chaos runs do not kill PostgreSQL, cut the network, or fill the
  disk.
- **The chaos witness is in the same database.** The handler's own table is separate from the
  queue's tables and written on its own connections, but one PostgreSQL holds both.
- **A lease shorter than about a second is fragile when workers start.** One control run with a
  400 ms lease and four new worker processes had 14 leases expire on live workers
  ([output](bench/short-lease.txt)). Every job still succeeded, and the same command passed when
  run again. The same test with a 1 s lease passed 5 times out of 5. The cause was not
  established.

## What the results suggest changing

None of these is done, and none is measured. They are where the evidence above points.

1. **Complete a job in one round trip.** Five statements become one, the session stops waiting
   between them, and the job's row is locked for less time.
2. **Run few workers with many handlers each.** With the same 160 handlers, 4 workers waited
   less for row locks than 16 and drained as fast.
3. **Wake fewer workers per notification**, or skip the notification when workers are already
   busy.
4. **Decide where a recovered job goes.** Today it goes to the back of the queue.
5. **Let a claim wait a moment for more free handlers**, so that it takes more than 3 jobs.
