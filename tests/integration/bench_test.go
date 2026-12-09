//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/bench"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// benchRunner runs the built cmd/bench against the test database. Each bench
// run makes and drops a schema of its own there.
type benchRunner struct {
	bin   string
	admin *pgxpool.Pool
}

func newBenchRunner(t *testing.T) *benchRunner {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "bench")
	build := osexec.Command("go", "build", "-o", bin, "github.com/anthonychanng/queueflow/cmd/bench")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build cmd/bench: %v\n%s", err, out)
	}
	admin, err := store.Open(t.Context(), os.Getenv("QUEUEFLOW_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	return &benchRunner{bin: bin, admin: admin}
}

// run executes one bench command line and returns its exit code and output.
func (b *benchRunner) run(t *testing.T, args ...string) cliResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cmd := osexec.CommandContext(ctx, b.bin, args...)
	cmd.Env = append(os.Environ(), "QUEUEFLOW_BENCH_DATABASE_URL="+os.Getenv("QUEUEFLOW_TEST_DATABASE_URL"))
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	var exit *osexec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatalf("run bench %q: %v", args, err)
	}
	return cliResult{cmd.ProcessState.ExitCode(), stdout.String(), stderr.String()}
}

// results reads a results file the bench command wrote.
func (b *benchRunner) results(t *testing.T, file string) []bench.Result {
	t.Helper()
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	results, err := bench.ReadResults(f)
	if err != nil {
		t.Fatal(err)
	}
	return results
}

// leftNothingBehind checks that a finished bench command dropped its schema and
// closed its sessions, which for a chaos run means its worker processes are gone.
func (b *benchRunner) leftNothingBehind(t *testing.T) {
	t.Helper()
	var schemas int
	if err := b.admin.QueryRow(t.Context(),
		`SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'qf\_bench\_%'`).Scan(&schemas); err != nil {
		t.Fatal(err)
	}
	if schemas != 0 {
		t.Errorf("%d benchmark schemas were left in the database", schemas)
	}
	// A killed process's session can take a moment to be noticed by the server.
	eventually(t, 10*time.Second, "the benchmark's sessions to close", func() bool {
		var sessions int
		if err := b.admin.QueryRow(t.Context(),
			`SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'queueflow-bench%'`).Scan(&sessions); err != nil {
			t.Fatal(err)
		}
		return sessions == 0
	})
}

// A drain run through the real program: every job is run by a real worker, the
// handler's own count agrees with the queue's records, and the result file says
// what was measured and on what.
func TestBenchDrainRunsEveryJobOnce(t *testing.T) {
	b := newBenchRunner(t)
	out := filepath.Join(t.TempDir(), "drain.jsonl")
	got := b.run(t, "run", "-prefill", "-jobs", "600", "-workers", "3", "-batch", "5", "-label", "test", "-out", out)
	if got.code != bench.ExitOK || !strings.Contains(got.stdout, "drain: 600 jobs, 3 workers, batch 5, notify on") ||
		strings.Contains(got.stdout, "FAILED") || strings.Contains(got.stdout, "NOT USABLE") {
		t.Fatalf("bench run = exit %d\nstdout:\n%s\nstderr:\n%s", got.code, got.stdout, got.stderr)
	}
	results := b.results(t, out)
	if len(results) != 1 {
		t.Fatalf("the results file holds %d results, want 1", len(results))
	}
	r := results[0]
	if !r.Valid() || r.Mode != "drain" || r.Label != "test" || r.Jobs != 600 || r.Workers != 3 || r.Batch != 5 || r.Concurrency != 5 || !r.Notify {
		t.Errorf("result describes the run as %+v", r)
	}
	if want := (bench.Check{Jobs: 600, Succeeded: 600, RanOnce: 600, MostRuns: 1, Attempts: 600}); r.Check != want {
		t.Errorf("check = %+v, want %+v", r.Check, want)
	}
	// 600 jobs in claims of at most 5 is at least 120 claims.
	c := r.Claims
	if c.WithJobs < 120 || c.JobsPerClaim <= 0 || c.JobsPerClaim > 5 || c.Latency.P50 <= 0 || c.Latency.P99 < c.Latency.P50 || c.Latency.Max < c.Latency.P99 {
		t.Errorf("claims = %+v", c)
	}
	if r.PerSecond <= 0 || r.Seconds <= 0 || r.EnqueuePerSec <= 0 || r.StartLatency.P50 <= 0 || r.StartLatency.P99 < r.StartLatency.P50 {
		t.Errorf("timings: %v jobs/s over %v s, enqueue %v jobs/s, start latency %+v", r.PerSecond, r.Seconds, r.EnqueuePerSec, r.StartLatency)
	}
	// The figures are tied together: jobs over the measured span is the rate.
	if rate := float64(r.Jobs) / r.Seconds; rate < r.PerSecond*0.999 || rate > r.PerSecond*1.001 {
		t.Errorf("%d jobs over %v s is %v jobs/s, but the result says %v", r.Jobs, r.Seconds, rate, r.PerSecond)
	}
	if r.Env.Postgres == "" || r.Env.Go == "" || r.Env.Settings["synchronous_commit"] != "on" || r.Env.Settings["max_connections"] == "" || len(r.Env.Revision) < 7 {
		t.Errorf("environment = %+v", r.Env)
	}
	if r.Load.WALBytes <= 0 || r.Load.WALBytesPerJob <= 0 || r.Load.Seconds < r.Seconds*0.9 || len(r.Waits) == 0 {
		t.Errorf("load = %+v, session states = %+v", r.Load, r.Waits)
	}
	b.leftNothingBehind(t)

	// Continuing the same command with the same file runs only what is missing.
	got = b.run(t, "run", "-prefill", "-jobs", "600", "-workers", "3", "-batch", "5", "-label", "test", "-out", out, "-runs", "2", "-continue")
	if got.code != bench.ExitOK || strings.Count(got.stdout, "drain: 600 jobs") != 1 {
		t.Fatalf("continued bench run = exit %d\nstdout:\n%s\nstderr:\n%s", got.code, got.stdout, got.stderr)
	}
	if results = b.results(t, out); len(results) != 2 || !results[1].Valid() {
		t.Errorf("after continuing, the file holds %d results", len(results))
	}

	report := b.run(t, "report", out)
	if report.code != bench.ExitOK || !strings.Contains(report.stdout, "| test | 3 | 5 | on | 600 | 2 |") {
		t.Errorf("bench report = exit %d:\n%s%s", report.code, report.stdout, report.stderr)
	}
}

// Jobs arrive while idle workers wait. With notifications a job starts as soon
// as it is enqueued. Without them it waits for the next poll, which this test
// sets two seconds apart, so the two cases cannot be mistaken for each other.
func TestBenchFlowMeasuresWhatNotifyChanges(t *testing.T) {
	b := newBenchRunner(t)
	out := filepath.Join(t.TempDir(), "flow.jsonl")
	for _, notify := range []string{"-notify=true", "-notify=false"} {
		got := b.run(t, "run", "-jobs", "100", "-rate", "200", "-workers", "2", "-batch", "5", "-poll", "2s", notify,
			"-sync-commit", "off", "-out", out)
		if got.code != bench.ExitOK {
			t.Fatalf("bench run %s = exit %d\nstdout:\n%s\nstderr:\n%s", notify, got.code, got.stdout, got.stderr)
		}
	}
	results := b.results(t, out)
	if len(results) != 2 {
		t.Fatalf("the results file holds %d results, want 2", len(results))
	}
	with, without := results[0], results[1]
	for _, r := range results {
		if !r.Valid() || r.Mode != "flow" || r.Rate != 200 || r.Check.RanOnce != 100 || r.Check.Succeeded != 100 || r.Check.Attempts != 100 {
			t.Errorf("flow result = %+v", r)
		}
		// The setting was applied to the benchmark's sessions, and the result says so.
		if got := r.Env.Settings["synchronous_commit"]; !strings.HasPrefix(got, "off") {
			t.Errorf("synchronous_commit recorded as %q, want off", got)
		}
		// 100 jobs at 200 a second take half a second to offer.
		if r.EnqueueSeconds < 0.45 || r.EnqueueSeconds > 1.5 {
			t.Errorf("enqueue took %v s, want about 0.5", r.EnqueueSeconds)
		}
	}
	if !with.Notify || without.Notify {
		t.Fatalf("notify recorded as %t and %t", with.Notify, without.Notify)
	}
	if with.StartLatency.P50 >= 500 {
		t.Errorf("with notifications a job waited %v ms (p50) to start, want well under the 2 s poll", with.StartLatency.P50)
	}
	if without.StartLatency.P50 < 1000 || without.StartLatency.P50 > 2500 {
		t.Errorf("without notifications a job waited %v ms (p50) to start, want between 1 and 2 s: the wait for the next poll", without.StartLatency.P50)
	}
	b.leftNothingBehind(t)
}

// The chaos run through the real program: worker processes are killed while
// they hold jobs, and still no job is lost and every repeated run is accounted
// for by a kill.
func TestBenchChaosLosesNoJob(t *testing.T) {
	b := newBenchRunner(t)
	out := filepath.Join(t.TempDir(), "chaos.jsonl")
	got := b.run(t, "chaos", "-jobs", "1500", "-workers", "3", "-concurrency", "8", "-min-ms", "20", "-max-ms", "60",
		"-kill-min", "400ms", "-kill-max", "800ms", "-lease", "1s", "-poll", "100ms", "-reap", "250ms", "-seed", "42", "-out", out)
	if got.code != bench.ExitOK || strings.Contains(got.stdout, "FAILED") {
		t.Fatalf("bench chaos = exit %d\nstdout:\n%s\nstderr:\n%s", got.code, got.stdout, got.stderr)
	}
	results := b.results(t, out)
	if len(results) != 1 || results[0].Chaos == nil {
		t.Fatalf("results = %+v", results)
	}
	r, c := results[0], results[0].Chaos
	if !r.OK() || r.Mode != "chaos" || c.Seed != 42 || c.UnexpectedExits != 0 {
		t.Errorf("result = %+v, chaos = %+v", r, c)
	}
	if c.Kills < 1 || c.Orphaned < 1 {
		t.Fatalf("%d kills cut short %d attempts; the run did not test recovery", c.Kills, c.Orphaned)
	}
	check := r.Check
	if check.Jobs != 1500 || check.Succeeded != 1500 || check.NeverRan != 0 || check.Unexplained != 0 || check.UnexplainedRuns != 0 {
		t.Errorf("check = %+v", check)
	}
	// Every attempt beyond one per job is one a kill cut short, and no job can
	// have run more often than once plus the attempts it lost.
	if check.Attempts != 1500+c.Orphaned || check.RanMoreThanOne > c.Orphaned || check.RanOnce+check.RanMoreThanOne != 1500 {
		t.Errorf("check = %+v with %d attempts cut short", check, c.Orphaned)
	}
	// A killed worker's jobs come back when their lease runs out. The last
	// heartbeat was at most a third of a lease before the kill, so that is two
	// thirds of the 1 s lease or more, plus the wait for the next recovery pass.
	if c.Requeue.P50 < 600 || c.Requeue.Max > 10_000 || c.Rerun.P50 < c.Requeue.P50 {
		t.Errorf("recovery: back in the queue %+v, running again %+v", c.Requeue, c.Rerun)
	}
	b.leftNothingBehind(t)
}

// chaosSchema is a migrated schema that also holds the chaos run's tables.
func chaosSchema(t *testing.T) (*pgxpool.Pool, *store.Store) {
	t.Helper()
	pool := newDatabase(t, true)
	if err := bench.CreateChaosTables(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	return pool, newStore(t, pool, immediateRetry)
}

func claimAs(t *testing.T, s *store.Store, worker string) store.ClaimedJob {
	t.Helper()
	claimed, err := s.Claim(t.Context(), store.ClaimRequest{Queue: jobs.DefaultQueue, Limit: 1, WorkerID: worker, Lease: time.Minute})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim as %s = %d jobs, %v", worker, len(claimed), err)
	}
	return claimed[0]
}

// ranOn records what the chaos handler records when it starts a job.
func ranOn(t *testing.T, pool *pgxpool.Pool, job store.ClaimedJob, worker string) {
	t.Helper()
	exec(t, pool, `INSERT INTO bench_executions (job_id, attempt, worker_id) VALUES ($1, $2, $3)`, job.JobID, job.Attempt, worker)
}

// killedMidJob leaves one job in the state a kill leaves it in: its first
// attempt ran on w0-0 and was closed as lease_expired, and it is queued again.
// kill, when not empty, is the worker whose kill is recorded around the moment
// the lease was recovered.
func killedMidJob(t *testing.T, pool *pgxpool.Pool, s *store.Store, kill string) {
	t.Helper()
	enqueue(t, pool, jobSpec{})
	first := claimAs(t, s, "w0-0")
	ranOn(t, pool, first, "w0-0")
	if kill != "" {
		exec(t, pool, `INSERT INTO bench_kills (worker_id) VALUES ($1)`, kill)
	}
	expireLease(t, pool, first.JobID)
	if r, err := s.RecoverExpired(t.Context(), 10); err != nil || r.Requeued != 1 {
		t.Fatalf("recover = %+v, %v", r, err)
	}
	exec(t, pool, `UPDATE bench_kills SET killed_after = clock_timestamp()`)
}

// finishAs runs the queued job to success on worker, as the chaos handler would.
func finishAs(t *testing.T, pool *pgxpool.Pool, s *store.Store, worker string) store.ClaimedJob {
	t.Helper()
	job := claimAs(t, s, worker)
	ranOn(t, pool, job, worker)
	if err := s.Complete(t.Context(), job.Lease, nil); err != nil {
		t.Fatal(err)
	}
	return job
}

func requireProblems(t *testing.T, problems []string, want ...string) {
	t.Helper()
	if len(problems) != len(want) {
		t.Fatalf("problems = %q, want %d of them: %q", problems, len(want), want)
	}
	for i := range want {
		if !strings.Contains(problems[i], want[i]) {
			t.Errorf("problem %d = %q, want it to mention %q", i, problems[i], want[i])
		}
	}
}

// The chaos check accepts a second run of a job only when a recorded kill cut
// the first one short. Each case below is one way a run can go wrong that the
// check must not let through.
func TestChaosCheckAcceptsOnlyRerunsThatAKillExplains(t *testing.T) {
	t.Run("a job cut short by a kill and run again is accepted", func(t *testing.T) {
		pool, s := chaosSchema(t)
		killedMidJob(t, pool, s, "w0-0")
		finishAs(t, pool, s, "w1-0")
		finishOther := func() { // a second job that no kill touched
			enqueue(t, pool, jobSpec{})
			finishAs(t, pool, s, "w1-0")
		}
		finishOther()
		check, recovery, problems, err := bench.CheckChaos(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		requireProblems(t, problems)
		want := bench.Check{Jobs: 2, Succeeded: 2, RanOnce: 1, RanMoreThanOne: 1, MostRuns: 2, Attempts: 3}
		if check != want {
			t.Errorf("check = %+v, want %+v", check, want)
		}
		if recovery.Orphaned != 1 || recovery.Requeue.P50 <= 0 || recovery.Rerun.P50 < recovery.Requeue.P50 || recovery.Rerun.Max > 60_000 {
			t.Errorf("recovery = %+v", recovery)
		}
	})

	t.Run("a worker killed after claiming and before its handler started", func(t *testing.T) {
		pool, s := chaosSchema(t)
		killedMidJob(t, pool, s, "w0-0")
		exec(t, pool, `DELETE FROM bench_executions`) // the first attempt never reached the handler
		finishAs(t, pool, s, "w1-0")
		check, recovery, problems, err := bench.CheckChaos(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		requireProblems(t, problems)
		if check.RanOnce != 1 || check.RanMoreThanOne != 0 || check.Attempts != 2 || recovery.Orphaned != 1 {
			t.Errorf("check = %+v, recovery = %+v", check, recovery)
		}
	})

	t.Run("a lease that expired with no kill is not explained", func(t *testing.T) {
		pool, s := chaosSchema(t)
		killedMidJob(t, pool, s, "")
		finishAs(t, pool, s, "w1-0")
		check, recovery, problems, err := bench.CheckChaos(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		requireProblems(t, problems, "1 attempts did not succeed and no kill explains them", "1 jobs ran more often than kills explain")
		if check.Unexplained != 1 || check.UnexplainedRuns != 1 || recovery.Orphaned != 0 {
			t.Errorf("check = %+v, recovery = %+v", check, recovery)
		}
	})

	t.Run("a kill of another worker explains nothing", func(t *testing.T) {
		pool, s := chaosSchema(t)
		killedMidJob(t, pool, s, "w3-0")
		finishAs(t, pool, s, "w1-0")
		_, _, problems, err := bench.CheckChaos(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		requireProblems(t, problems, "1 attempts did not succeed and no kill explains them", "1 jobs ran more often than kills explain")
	})

	t.Run("a lease lost before the worker was killed is not explained by the kill", func(t *testing.T) {
		pool, s := chaosSchema(t)
		killedMidJob(t, pool, s, "")
		// The worker is killed only now, after its lease had already been recovered.
		exec(t, pool, `INSERT INTO bench_kills (worker_id, killed_after) VALUES ('w0-0', clock_timestamp())`)
		finishAs(t, pool, s, "w1-0")
		_, _, problems, err := bench.CheckChaos(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		requireProblems(t, problems, "1 attempts did not succeed and no kill explains them", "1 jobs ran more often than kills explain")
	})

	t.Run("a kill that was started and never confirmed explains nothing", func(t *testing.T) {
		pool, s := chaosSchema(t)
		killedMidJob(t, pool, s, "w0-0")
		exec(t, pool, `UPDATE bench_kills SET killed_after = NULL`)
		finishAs(t, pool, s, "w1-0")
		_, _, problems, err := bench.CheckChaos(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		requireProblems(t, problems, "1 attempts did not succeed and no kill explains them", "1 jobs ran more often than kills explain")
	})

	t.Run("a job that is still queued is lost", func(t *testing.T) {
		pool, s := chaosSchema(t)
		killedMidJob(t, pool, s, "w0-0") // recovered, and then never run again
		check, _, problems, err := bench.CheckChaos(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		requireProblems(t, problems, "1 jobs were lost")
		if check.Succeeded != 0 || check.Jobs != 1 {
			t.Errorf("check = %+v", check)
		}
	})

	t.Run("a job that succeeded without its handler running", func(t *testing.T) {
		pool, s := chaosSchema(t)
		enqueue(t, pool, jobSpec{})
		job := claimAs(t, s, "w0-0")
		if err := s.Complete(t.Context(), job.Lease, nil); err != nil {
			t.Fatal(err)
		}
		check, _, problems, err := bench.CheckChaos(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		requireProblems(t, problems, "1 jobs never ran")
		if check.NeverRan != 1 || check.Succeeded != 1 {
			t.Errorf("check = %+v", check)
		}
	})

	t.Run("a handler run the queue has no attempt for", func(t *testing.T) {
		pool, s := chaosSchema(t)
		enqueue(t, pool, jobSpec{})
		job := finishAs(t, pool, s, "w0-0")
		// The same job ran again, on a worker the queue never gave it to.
		exec(t, pool, `INSERT INTO bench_executions (job_id, attempt, worker_id) VALUES ($1, 2, 'w1-0')`, job.JobID)
		check, _, problems, err := bench.CheckChaos(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		requireProblems(t, problems, "1 jobs ran more often than kills explain", "1 handler runs match no attempt the queue recorded")
		if check.RanMoreThanOne != 1 || check.MostRuns != 2 || check.Attempts != 1 {
			t.Errorf("check = %+v", check)
		}
	})

	t.Run("a handler run recorded under another worker's name", func(t *testing.T) {
		pool, s := chaosSchema(t)
		enqueue(t, pool, jobSpec{})
		job := claimAs(t, s, "w0-0")
		ranOn(t, pool, job, "w1-0") // the queue gave the job to w0-0
		if err := s.Complete(t.Context(), job.Lease, nil); err != nil {
			t.Fatal(err)
		}
		_, _, problems, err := bench.CheckChaos(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		requireProblems(t, problems, "1 handler runs match no attempt the queue recorded")
	})
}

// The mechanism behind the lock waits that docs/benchmarks.md measures with many
// workers.
//
// A claim reads the queue as it was when its statement began. If another worker
// claims a row after that moment and commits before this claim reaches the row,
// SKIP LOCKED does not skip it, because nothing holds it any more. PostgreSQL
// locks the row's newest version, checks the conditions again, finds the job
// running, and leaves it out of the result. The lock stays until the claim's
// transaction ends. Until then the worker that owns the job cannot complete it.
//
// The slow claim here is the claim statement's locking read with one condition
// added: a wait on an advisory lock, which holds the read between taking its
// snapshot and reaching the row for as long as the test needs.
func TestAClaimThatLosesARowKeepsItLockedUntilItCommits(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	id := enqueue(t, pool, jobSpec{})

	key := rand.Int64()
	gate, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { // if the test fails early, do not leave the slow claim waiting
		_, _ = gate.Exec(context.Background(), `SELECT pg_advisory_unlock_all()`)
		gate.Release()
	})
	if _, err := gate.Exec(t.Context(), `SELECT pg_advisory_lock($1)`, key); err != nil {
		t.Fatal(err)
	}

	slow := begin(t, pool)
	type picked struct {
		ids []string
		err error
	}
	slowDone := make(chan picked, 1)
	go func() {
		rows, err := slow.Query(t.Context(), `
			SELECT id::text
			FROM jobs
			WHERE status = 'queued'
			  AND queue = 'default'
			  AND next_run_at <= clock_timestamp()
			  AND attempts < max_attempts
			  AND pg_advisory_xact_lock_shared($1) IS NOT NULL
			ORDER BY priority DESC, next_run_at, id
			LIMIT 10
			FOR UPDATE SKIP LOCKED`, key)
		if err != nil {
			slowDone <- picked{err: err}
			return
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		slowDone <- picked{ids, err}
	}()
	eventually(t, 10*time.Second, "the slow claim to reach the row", func() bool {
		var waiting int
		if err := pool.QueryRow(t.Context(), `
			SELECT count(*) FROM pg_locks
			WHERE locktype = 'advisory' AND NOT granted
			  AND (classid::bigint << 32) | objid::bigint = $1`, key).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		return waiting == 1
	})

	// The slow claim has its snapshot and has locked nothing yet. Another worker
	// claims the job with the real claim and commits.
	winner := claimOne(t, s, jobs.DefaultQueue)
	if winner.JobID != id {
		t.Fatalf("claimed %s, want %s", winner.JobID, id)
	}
	if _, err := gate.Exec(t.Context(), `SELECT pg_advisory_unlock($1)`, key); err != nil {
		t.Fatal(err)
	}
	var got picked
	select {
	case got = <-slowDone:
	case <-time.After(10 * time.Second):
		t.Fatal("the slow claim did not finish")
	}
	// It lost the job, as it must: one job is never given to two workers.
	if got.err != nil || len(got.ids) != 0 {
		t.Fatalf("the slow claim returned %v, %v; want no jobs", got.ids, got.err)
	}

	// But its open transaction holds the job's row.
	_, err = pool.Exec(t.Context(), `SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE NOWAIT`, id)
	requirePGError(t, err, "55P03") // lock_not_available
	short, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	err = s.Complete(short, winner.Lease, nil)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Complete while the slow claim is open = %v, want it to wait", err)
	}
	if got := loadJob(t, pool, id); got.status != "running" {
		t.Fatalf("job is %s, want running", got.status)
	}

	// When the slow claim's transaction ends, the owner can finish the job.
	if err := slow.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s.Complete(t.Context(), winner.Lease, nil); err != nil {
		t.Fatalf("Complete after the slow claim committed: %v", err)
	}
	if got := loadJob(t, pool, id); got.status != "succeeded" {
		t.Errorf("job is %s, want succeeded", got.status)
	}
}
