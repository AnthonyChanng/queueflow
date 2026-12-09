//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/anthonychanng/queueflow/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

// widePool gives a worker one connection per handler plus its claim loop,
// listener, and recovery loop, as cmd/worker does.
func widePool(t *testing.T, base *pgxpool.Pool, conns int32) *pgxpool.Pool {
	t.Helper()
	config := base.Config()
	config.MaxConns = conns
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

type runningWorker struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// runWorker starts a worker with fast test timings unless cfg sets them, logging
// to the test's output unless cfg has a logger. The test's cleanup stops it before
// the database is dropped.
func runWorker(t *testing.T, s *store.Store, c catalog.Catalog, cfg worker.Config) *runningWorker {
	t.Helper()
	if cfg.Lease == 0 {
		cfg.Lease = 3 * time.Second
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 20 * time.Millisecond
	}
	if cfg.ReapInterval == 0 {
		cfg.ReapInterval = 50 * time.Millisecond
	}
	if cfg.WorkerID == "" {
		cfg.WorkerID = "worker-" + t.Name()
	}
	if cfg.Logger == nil { // a test that reads the log supplies its own
		cfg.Logger = slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	w, err := worker.New(s, c, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &runningWorker{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		r.err = w.Run(ctx)
	}()
	t.Cleanup(func() {
		if err := r.stop(t); err != nil {
			t.Errorf("worker stopped with: %v", err)
		}
	})
	return r
}

// stop starts a graceful shutdown and waits for Run to return. It is safe to call
// from any goroutine and more than once.
func (r *runningWorker) stop(t *testing.T) error {
	t.Helper()
	r.cancel()
	select {
	case <-r.done:
		return r.err
	case <-time.After(30 * time.Second):
		return errors.New("worker did not stop within 30s")
	}
}

// syncBuffer collects log output written from several goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// eventually polls cond until it holds or the timeout passes.
func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func statusIs(t *testing.T, pool *pgxpool.Pool, id, status string) func() bool {
	return func() bool { return loadJob(t, pool, id).status == status }
}

func submit(t *testing.T, s *store.Store, kind, payload string, maxAttempts int) string {
	t.Helper()
	sub := jobs.Submission{Kind: kind, Payload: json.RawMessage(payload)}
	if maxAttempts > 0 {
		sub.MaxAttempts = &maxAttempts
	}
	e, err := s.Enqueue(t.Context(), sub)
	if err != nil {
		t.Fatal(err)
	}
	return e.JobID
}

func jobResult(t *testing.T, pool *pgxpool.Pool, id string) string {
	t.Helper()
	var result string
	if err := pool.QueryRow(t.Context(), `SELECT coalesce(result::text, '') FROM jobs WHERE id = $1`, id).Scan(&result); err != nil {
		t.Fatal(err)
	}
	return result
}

// testKind builds a catalog kind for one test. Its payload is not checked.
func testKind(name string, handle jobs.Handler) catalog.Kind {
	return catalog.Kind{Name: name, Validate: func(json.RawMessage) error { return nil }, Handle: handle}
}

func TestWorkerRunsJobsToTheirFinalState(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	ok := submit(t, s, "numbers.aggregate", `{"numbers":[4,-2,9]}`, 0)
	flaky := submit(t, s, "demo.flaky", `{"fail_times":2}`, 3)
	exhausted := submit(t, s, "demo.flaky", `{"fail_times":2}`, 2)
	overflow := submit(t, s, "numbers.aggregate", `{"numbers":[9223372036854775807,1]}`, 3)
	runWorker(t, s, catalog.Default(), worker.Config{Concurrency: 2})

	for _, id := range []string{ok, flaky, exhausted, overflow} {
		eventually(t, 10*time.Second, "job "+id+" to finish", func() bool {
			status := loadJob(t, pool, id).status
			return status == "succeeded" || status == "dead"
		})
	}
	if got := jobResult(t, pool, ok); got != `{"count":3,"sum":11,"min":-2,"max":9}` {
		t.Errorf("aggregate result = %s", got)
	}
	if row := loadJob(t, pool, flaky); row.status != "succeeded" || row.attempts != 3 {
		t.Errorf("flaky job = %+v, want succeeded on attempt 3", row)
	}
	if got := jobResult(t, pool, flaky); got != `{"attempt":3}` {
		t.Errorf("flaky result = %s", got)
	}
	if row := loadJob(t, pool, exhausted); row.status != "dead" || row.attempts != 2 || row.lastError != "planned failure on attempt 2 of 2" {
		t.Errorf("exhausted job = %+v, want dead after 2 attempts", row)
	}
	// A permanent error ends the job on its first attempt.
	if row := loadJob(t, pool, overflow); row.status != "dead" || row.attempts != 1 {
		t.Errorf("overflow job = %+v, want dead after 1 attempt", row)
	}
	for _, a := range loadAttempts(t, pool, overflow) {
		if a.class != "permanent" {
			t.Errorf("overflow attempt = %+v, want a permanent failure", a)
		}
	}
}

func TestWorkerRecordsPanicsUnknownKindsAndInvalidResults(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	c := catalog.New(
		testKind("test.panic_once", func(_ context.Context, job jobs.Job) (json.RawMessage, error) {
			if job.Attempt == 1 {
				panic("boom")
			}
			return json.RawMessage(`{"ok":true}`), nil
		}),
		testKind("test.bad_result", func(context.Context, jobs.Job) (json.RawMessage, error) {
			return json.RawMessage(`{"unterminated":`), nil
		}),
	)
	panicky := submit(t, s, "test.panic_once", `{}`, 3)
	bad := submit(t, s, "test.bad_result", `{}`, 3)
	// The API rejects unknown kinds, so this simulates a newer API than worker.
	unknown := submit(t, s, "unknown.kind", `{}`, 3)
	runWorker(t, s, c, worker.Config{Concurrency: 2})

	eventually(t, 10*time.Second, "the panicking job to succeed", statusIs(t, pool, panicky, "succeeded"))
	eventually(t, 10*time.Second, "the bad-result job to die", statusIs(t, pool, bad, "dead"))
	eventually(t, 10*time.Second, "the unknown-kind job to die", statusIs(t, pool, unknown, "dead"))

	if a := loadAttempts(t, pool, panicky); len(a) != 2 || a[0].code != worker.CodePanic || a[0].class != "retryable" ||
		a[0].summary != "panic: boom" || a[1].status != "succeeded" {
		t.Errorf("panicking job attempts = %+v", a)
	}
	if a := loadAttempts(t, pool, bad); len(a) != 1 || a[0].code != worker.CodeInvalidResult || a[0].class != "permanent" {
		t.Errorf("bad-result attempts = %+v", a)
	}
	if a := loadAttempts(t, pool, unknown); len(a) != 1 || a[0].code != worker.CodeUnsupportedKind || a[0].class != "permanent" {
		t.Errorf("unknown-kind attempts = %+v", a)
	}
}

func TestWorkerHeartbeatKeepsALongJob(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	// The job runs for more than five lease durations. The same worker recovers
	// expired leases every 50ms, so a missed heartbeat would show as a second attempt.
	id := submit(t, s, "demo.sleep", `{"ms":2000}`, 3)
	runWorker(t, s, catalog.Default(), worker.Config{Lease: 400 * time.Millisecond})

	eventually(t, 10*time.Second, "the long job to succeed", statusIs(t, pool, id, "succeeded"))
	if row := loadJob(t, pool, id); row.attempts != 1 {
		t.Fatalf("long job took %d attempts, want 1", row.attempts)
	}
}

func TestWorkerCancelsAHandlerThatLostItsLease(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	started := make(chan struct{}, 1)
	causes := make(chan error, 1)
	c := catalog.New(testKind("test.wait", func(ctx context.Context, job jobs.Job) (json.RawMessage, error) {
		if job.Attempt > 1 {
			return json.RawMessage(`{"attempt":2}`), nil
		}
		started <- struct{}{}
		<-ctx.Done()
		causes <- context.Cause(ctx)
		return nil, ctx.Err()
	}))
	id := submit(t, s, "test.wait", `{}`, 3)
	runWorker(t, s, c, worker.Config{Lease: 600 * time.Millisecond})

	<-started
	// Simulate a pause long enough for the lease to lapse: the next heartbeat finds
	// it expired, and recovery hands the job to a new attempt.
	expireLease(t, pool, id)
	select {
	case cause := <-causes:
		if cause == nil || cause.Error() != "the worker lost the job's lease" {
			t.Fatalf("handler cancelled with cause %v", cause)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the handler was not cancelled after its lease expired")
	}
	eventually(t, 10*time.Second, "the second attempt to succeed", statusIs(t, pool, id, "succeeded"))
	a := loadAttempts(t, pool, id)
	if len(a) != 2 || a[0].status != "lease_expired" || a[1].status != "succeeded" {
		t.Fatalf("attempts = %+v", a)
	}
}

func TestWorkerStopsAHandlerWhenHeartbeatsCannotGetThrough(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	started := make(chan struct{}, 1)
	causes := make(chan error, 1)
	c := catalog.New(testKind("test.wait", func(ctx context.Context, job jobs.Job) (json.RawMessage, error) {
		if job.Attempt > 1 {
			return json.RawMessage(`{"attempt":2}`), nil
		}
		started <- struct{}{}
		<-ctx.Done()
		causes <- context.Cause(ctx)
		return nil, ctx.Err()
	}))
	id := submit(t, s, "test.wait", `{}`, 3)
	runWorker(t, s, c, worker.Config{Lease: 600 * time.Millisecond})
	<-started

	// Hold the job's row lock, so every heartbeat blocks and times out, as if the
	// database were unreachable. The worker cannot learn whether the lease lapsed,
	// so it must stop the handler by its own deadline.
	tx := begin(t, pool)
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE`, id); err != nil {
		t.Fatal(err)
	}
	locked := time.Now()
	select {
	case cause := <-causes:
		if cause == nil || cause.Error() != "the worker lost the job's lease" {
			t.Fatalf("handler cancelled with cause %v", cause)
		}
		// The deadline is at most one lease after the last successful heartbeat.
		if waited := time.Since(locked); waited > 600*time.Millisecond+200*time.Millisecond {
			t.Fatalf("handler ran %s past the last heartbeat with a 600ms lease", waited)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the handler kept running after its lease could have expired")
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "recovery and a second attempt", statusIs(t, pool, id, "succeeded"))
	if a := loadAttempts(t, pool, id); len(a) != 2 || a[0].status != "lease_expired" {
		t.Fatalf("attempts = %+v", a)
	}
}

func TestWorkerDrainsRunningJobsAndClaimsNoMore(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	var running sync.WaitGroup
	running.Add(2)
	release := make(chan struct{})
	c := catalog.New(testKind("test.gate", func(ctx context.Context, job jobs.Job) (json.RawMessage, error) {
		running.Done()
		select {
		case <-release:
			return json.RawMessage(`{"done":true}`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	var ids []string
	for range 3 {
		ids = append(ids, submit(t, s, "test.gate", `{}`, 3))
	}
	w := runWorker(t, s, c, worker.Config{Concurrency: 2})
	running.Wait()

	stopped := make(chan error, 1)
	go func() { stopped <- w.stop(t) }()
	// Shutdown waits for the running handlers instead of cancelling them.
	select {
	case err := <-stopped:
		t.Fatalf("worker stopped before its handlers returned: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	if err := <-stopped; err != nil {
		t.Fatalf("graceful stop: %v", err)
	}
	var succeeded, queued int
	for _, id := range ids {
		switch row := loadJob(t, pool, id); {
		case row.status == "succeeded" && row.attempts == 1:
			succeeded++
		case row.status == "queued" && row.attempts == 0:
			queued++
		default:
			t.Errorf("job %s = %+v", id, row)
		}
	}
	if succeeded != 2 || queued != 1 {
		t.Fatalf("%d succeeded and %d still queued, want 2 and 1", succeeded, queued)
	}
}

func TestWorkerReleasesJobsAfterTheDrainTimeout(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, jobs.DefaultBackoff())
	id := submit(t, s, "demo.sleep", `{"ms":60000}`, 3)
	w := runWorker(t, s, catalog.Default(), worker.Config{DrainTimeout: 200 * time.Millisecond})
	eventually(t, 5*time.Second, "the job to start", statusIs(t, pool, id, "running"))

	start := time.Now()
	if err := w.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("stop took %s with a 200ms drain timeout", elapsed)
	}
	row := loadJob(t, pool, id)
	if row.status != "queued" || !row.due || row.attempts != 1 {
		t.Fatalf("released job = %+v, want queued and due at once", row)
	}
	a := loadAttempts(t, pool, id)
	if len(a) != 1 || a[0].status != "failed" || a[0].code != store.CodeWorkerShutdown || a[0].class != "retryable" {
		t.Fatalf("attempts = %+v", a)
	}
}

func TestWorkerReportsAHandlerThatIgnoresCancellation(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	unblock := make(chan struct{})
	var once sync.Once
	letGo := func() { once.Do(func() { close(unblock) }) }
	t.Cleanup(letGo)
	c := catalog.New(testKind("test.stubborn", func(context.Context, jobs.Job) (json.RawMessage, error) {
		<-unblock
		return nil, errors.New("finally")
	}))
	id := submit(t, s, "test.stubborn", `{}`, 3)
	logs := &syncBuffer{}
	w, err := worker.New(s, c, worker.Config{Lease: time.Second, PollInterval: 20 * time.Millisecond, DrainTimeout: 100 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	eventually(t, 5*time.Second, "the job to start", statusIs(t, pool, id, "running"))
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Run returned nil with a handler still running")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not give up on a handler that ignores cancellation")
	}
	// Its heartbeat stopped at cancellation, so the lease runs out and another
	// worker can recover the job.
	eventually(t, 5*time.Second, "the abandoned lease to expire", func() bool {
		var expired bool
		if err := pool.QueryRow(t.Context(), `SELECT lease_expires_at <= clock_timestamp() FROM jobs WHERE id = $1`, id).Scan(&expired); err != nil {
			t.Fatal(err)
		}
		return expired
	})

	// When the handler finally returns, its lease has expired, so the release is
	// refused and the job is left for recovery.
	before := snapshot(t, pool, id)
	letGo()
	eventually(t, 10*time.Second, "the late release to be refused", func() bool {
		return strings.Contains(logs.String(), "lease lost before the outcome was recorded")
	})
	if after := snapshot(t, pool, id); after != before {
		t.Fatalf("a late finalization changed the job:\nbefore %s\nafter  %s", before, after)
	}
}

func TestWorkerWakesOnNotification(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry, store.WithNotify())
	first := submit(t, s, "numbers.aggregate", `{"numbers":[1]}`, 0)
	// With a one-minute poll, only a notification can start the second job soon.
	runWorker(t, s, catalog.Default(), worker.Config{PollInterval: time.Minute, ReapInterval: time.Minute, Notify: true})
	// The claim that took the first job came back short, so the worker is now idle
	// until a notification, the poll a minute away, or recovery a minute away.
	eventually(t, 5*time.Second, "the first job", statusIs(t, pool, first, "succeeded"))

	start := time.Now()
	second := submit(t, s, "numbers.aggregate", `{"numbers":[2]}`, 0)
	eventually(t, 5*time.Second, "the notified job", statusIs(t, pool, second, "succeeded"))
	t.Logf("enqueue to success took %s", time.Since(start))
}

func TestWorkersShareAQueueWithoutDuplicates(t *testing.T) {
	const jobCount = 300
	base := newDatabase(t, true)
	pool := widePool(t, base, 3*(4+3))
	s := newStore(t, pool, immediateRetry, store.WithNotify())
	var mu sync.Mutex
	runs := map[string]int{}
	c := catalog.New(testKind("test.count", func(_ context.Context, job jobs.Job) (json.RawMessage, error) {
		mu.Lock()
		runs[job.ID]++
		mu.Unlock()
		return json.RawMessage(`{}`), nil
	}))
	for i := range 3 {
		runWorker(t, s, c, worker.Config{WorkerID: fmt.Sprintf("worker-%d", i), Concurrency: 4, Notify: true})
	}
	for range jobCount {
		submit(t, s, "test.count", `{}`, 0)
	}
	eventually(t, 30*time.Second, "every job to succeed", func() bool {
		var done int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE status = 'succeeded'`).Scan(&done); err != nil {
			t.Fatal(err)
		}
		return done == jobCount
	})
	var attempts int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM job_attempts`).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != jobCount {
		t.Fatalf("%d attempts for %d jobs, want one each", attempts, jobCount)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(runs) != jobCount {
		t.Fatalf("%d distinct jobs ran, want %d", len(runs), jobCount)
	}
	for id, n := range runs {
		if n != 1 {
			t.Fatalf("job %s ran %d times", id, n)
		}
	}
}

// OnClaim is how cmd/bench times claims. It is called once for every claim
// PostgreSQL answered, with the number of jobs that claim returned, whether or
// not there were any.
func TestWorkerReportsEveryClaim(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 2)
	s := newStore(t, pool, immediateRetry)
	const kind, total = "test.noop", 5
	for range total {
		submit(t, s, kind, `{}`, 0)
	}
	var mu sync.Mutex
	var withJobs, empty, claimed int
	var shortest = time.Hour
	noop := testKind(kind, func(context.Context, jobs.Job) (json.RawMessage, error) { return nil, nil })
	runWorker(t, s, catalog.New(noop), worker.Config{Concurrency: 2, BatchSize: 2, OnClaim: func(elapsed time.Duration, n int) {
		mu.Lock()
		defer mu.Unlock()
		if n > 0 {
			withJobs++
		} else {
			empty++
		}
		claimed += n
		shortest = min(shortest, elapsed)
	}})

	// The jobs are done, and the idle worker has polled at least once since.
	eventually(t, 10*time.Second, "every job to succeed and an empty claim to be reported", func() bool {
		var succeeded int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE status = 'succeeded'`).Scan(&succeeded); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		return succeeded == total && empty > 0
	})
	mu.Lock()
	defer mu.Unlock()
	// Five jobs in claims of at most two is at least three claims.
	if claimed != total || withJobs < 3 || withJobs > total {
		t.Errorf("%d claims reported %d jobs, want %d jobs in 3 to %d claims", withJobs, claimed, total, total)
	}
	if shortest <= 0 {
		t.Errorf("a claim was reported as taking %s", shortest)
	}
}
