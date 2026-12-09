#!/bin/sh
# Runs the measurements that docs/benchmarks.md reports.
#
#   scripts/bench.sh OUT_DIR [PART...]
#
# PART is any of: matrix, latency, flow, commit, work, chaos, spare, shape,
# interleave.
# With none, every part runs, in that order. Each part appends its results to
# OUT_DIR/PART.jsonl.
# A setup that already has its runs there is skipped, so a session that was
# interrupted can be started again with the same arguments.
#
# QUEUEFLOW_BENCH_DATABASE_URL names the PostgreSQL to measure. BENCH_BIN names a
# built cmd/bench; without it the script builds one from the working tree. Build
# from a clean checkout: every result records the commit it was built from and
# whether the tree had uncommitted changes.
set -eu

if [ $# -lt 1 ]; then
    echo "usage: scripts/bench.sh OUT_DIR [matrix|latency|flow|commit|work|chaos|spare|shape|interleave]..." >&2
    exit 2
fi
: "${QUEUEFLOW_BENCH_DATABASE_URL:?point it at the PostgreSQL to measure}"

out=$1
shift
[ $# -gt 0 ] || set -- matrix latency flow commit work chaos spare shape interleave
mkdir -p "$out"

bench=${BENCH_BIN:-}
if [ -z "$bench" ]; then
    dir=$(mktemp -d)
    trap 'rm -rf "$dir"' EXIT
    bench=$dir/bench
    go build -o "$bench" ./cmd/bench
fi

# Every worker runs up to 10 handlers at once in every setup, so batch 1 and
# batch 10 differ only in how many jobs one claim may take.
handlers=10
runs=3

# drain FILE WORKERS BATCH NOTIFY [FLAG...]: workers empty a backlog of 20,000 jobs.
# A later -concurrency or -runs among the flags replaces the one given here.
drain() {
    file=$1 workers=$2 batch=$3 notify=$4
    shift 4
    "$bench" run -prefill -jobs 20000 -workers "$workers" -batch "$batch" -concurrency "$handlers" \
        -notify="$notify" -runs "$runs" -continue -out "$out/$file.jsonl" "$@"
}

# flow FILE JOBS RATE WORKERS NOTIFY: jobs arrive while workers run. RATE 0 enqueues
# as fast as 8 connections can.
flow() {
    "$bench" run -jobs "$2" -rate "$3" -workers "$4" -batch 10 -concurrency "$handlers" \
        -notify="$5" -runs "$runs" -continue -out "$out/$1.jsonl"
}

for part in "$@"; do
    case $part in
    matrix)
        # The throughput matrix: workers x batch x notify.
        for workers in 1 4 16 32; do
            for batch in 1 10; do
                for notify in false true; do
                    drain matrix "$workers" "$batch" "$notify"
                done
            done
        done
        ;;
    latency)
        # How long a job waits to start when workers have spare capacity: 100 jobs
        # a second for 30 s, and 1,000 a second for 10 s.
        for notify in false true; do
            flow latency 3000 100 4 "$notify"
            flow latency 10000 1000 4 "$notify"
        done
        ;;
    flow)
        # Enqueuing as fast as possible while workers run.
        for workers in 4 16; do
            for notify in false true; do
                flow flow 20000 0 "$workers" "$notify"
            done
        done
        ;;
    commit)
        # The same drain with and without waiting for the WAL to reach disk.
        for workers in 4 16; do
            for wait in on off; do
                drain commit "$workers" 10 true -sync-commit "$wait"
            done
        done
        ;;
    work)
        # Handlers that take 20 ms. With N handlers the most that could finish is
        # N / 0.020 jobs a second.
        for workers in 4 16; do
            drain work "$workers" 10 true -handler-ms 20
        done
        ;;
    chaos)
        # 50,000 jobs, 4 worker processes, one killed every 5 to 10 s, ten times.
        "$bench" chaos -runs 10 -seed 1 -continue -out "$out/chaos.jsonl"
        ;;
    spare)
        # Kills with handler slots to spare: 48 jobs of 2 to 4 s for 64 handlers, so
        # a recovered job does not wait behind a backlog before it runs again.
        "$bench" chaos -jobs 48 -min-ms 2000 -max-ms 4000 -kill-min 1s -kill-max 2s \
            -label "spare capacity" -runs 10 -seed 101 -continue -out "$out/spare.jsonl"
        ;;
    shape)
        # The same 160 handlers as few workers with many handlers each, or many
        # workers with few: 4 x 40, 8 x 20, and 16 x 10. Only the number of claim
        # loops and connection pools differs.
        for split in 4x40 8x20 16x10; do
            drain shape "${split%x*}" 10 false -concurrency "${split#*x}"
        done
        ;;
    interleave)
        # Notify off and on by turns, five runs each, for the two setups where the
        # matrix ran all of one before all of the other and they came out apart.
        for n in 1 2 3 4 5; do
            for workers in 16 32; do
                for notify in false true; do
                    drain interleave "$workers" 10 "$notify" -runs "$n"
                done
            done
        done
        ;;
    *)
        echo "scripts/bench.sh: unknown part \"$part\"" >&2
        exit 2
        ;;
    esac
done
