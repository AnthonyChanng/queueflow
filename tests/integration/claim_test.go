//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

const testWorker = "test-worker"

// immediateRetry makes every retry due at once, so tests can claim it again
// without waiting.
var immediateRetry = jobs.Backoff{Base: time.Second, Cap: time.Minute, Random: func() float64 { return 0 }}

func newStore(t *testing.T, pool *pgxpool.Pool, backoff jobs.Backoff, opts ...store.Option) *store.Store {
	t.Helper()
	s, err := store.New(pool, backoff, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

type jobSpec struct {
	queue       string
	priority    int
	runAfter    string // PostgreSQL interval added to the current time, such as "-2 seconds"
	maxAttempts int
}

// enqueue inserts a queued job directly. M08 adds the real enqueue operation.
func enqueue(t *testing.T, pool *pgxpool.Pool, spec jobSpec) string {
	t.Helper()
	if spec.queue == "" {
		spec.queue = jobs.DefaultQueue
	}
	if spec.runAfter == "" {
		spec.runAfter = "0 seconds"
	}
	if spec.maxAttempts == 0 {
		spec.maxAttempts = jobs.DefaultMaxAttempts
	}
	var id string
	err := pool.QueryRow(t.Context(), `
		INSERT INTO jobs (id, queue, priority, next_run_at, max_attempts, kind, payload,
			request_fingerprint, fingerprint_version)
		VALUES (gen_random_uuid(), $1, $2, clock_timestamp() + $3::interval, $4,
			'numbers.aggregate', '{"numbers":[1,2,3]}', $5, 1)
		RETURNING id::text`,
		spec.queue, spec.priority, spec.runAfter, spec.maxAttempts, make([]byte, 32)).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func claim(t *testing.T, s *store.Store, queue string, limit int) []store.ClaimedJob {
	t.Helper()
	claimed, err := s.Claim(t.Context(), store.ClaimRequest{
		Queue: queue, Limit: limit, WorkerID: testWorker, Lease: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return claimed
}

func claimOne(t *testing.T, s *store.Store, queue string) store.ClaimedJob {
	t.Helper()
	claimed := claim(t, s, queue, 1)
	if len(claimed) != 1 {
		t.Fatalf("claimed %d jobs from %q, want 1", len(claimed), queue)
	}
	return claimed[0]
}

func ids(claimed []store.ClaimedJob) []string {
	out := make([]string, len(claimed))
	for i, job := range claimed {
		out[i] = job.JobID
	}
	return out
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

// snapshot captures a job and all of its attempts, including timestamps, so a
// test can show that a rejected call changed nothing.
func snapshot(t *testing.T, pool *pgxpool.Pool, id string) string {
	t.Helper()
	var state string
	if err := pool.QueryRow(t.Context(), `
		SELECT row_to_json(j)::text || coalesce(
			(SELECT json_agg(a ORDER BY a.attempt_number)::text FROM job_attempts a WHERE a.job_id = j.id), '[]')
		FROM jobs j WHERE j.id = $1`, id).Scan(&state); err != nil {
		t.Fatal(err)
	}
	return state
}

type jobRow struct {
	status, lastError                  string
	attempts, generation               int
	hasLease, hasResult, finished, due bool
}

func loadJob(t *testing.T, pool *pgxpool.Pool, id string) jobRow {
	t.Helper()
	var row jobRow
	err := pool.QueryRow(t.Context(), `
		SELECT status, coalesce(last_error, ''), attempts, scheduling_generation,
			lease_token IS NOT NULL, result IS NOT NULL, finished_at IS NOT NULL,
			next_run_at <= clock_timestamp()
		FROM jobs WHERE id = $1`, id).Scan(&row.status, &row.lastError, &row.attempts, &row.generation,
		&row.hasLease, &row.hasResult, &row.finished, &row.due)
	if err != nil {
		t.Fatal(err)
	}
	return row
}

type attemptRow struct {
	number, generation         int
	status, class, code, token string
	summary                    string
	finished                   bool
}

func loadAttempts(t *testing.T, pool *pgxpool.Pool, id string) []attemptRow {
	t.Helper()
	rows, err := pool.Query(t.Context(), `
		SELECT attempt_number, scheduling_generation, status, coalesce(error_class, ''),
			coalesce(error_code, ''), lease_token::text, coalesce(error_summary, ''), finished_at IS NOT NULL
		FROM job_attempts WHERE job_id = $1 ORDER BY attempt_number`, id)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []attemptRow
	for rows.Next() {
		var a attemptRow
		if err := rows.Scan(&a.number, &a.generation, &a.status, &a.class, &a.code, &a.token, &a.summary, &a.finished); err != nil {
			t.Fatal(err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestConcurrentClaimersClaimEachJobOnce(t *testing.T) {
	const jobCount, claimers, batch = 10_000, 8, 25
	base := newDatabase(t, true)
	exec(t, base, `INSERT INTO jobs (id, kind, payload, request_fingerprint, fingerprint_version)
		SELECT gen_random_uuid(), 'numbers.aggregate', '{}', $1, 1 FROM generate_series(1, $2)`,
		make([]byte, 32), jobCount)

	// The shared test pool allows four connections. Give each claimer its own so
	// all eight statements can run at the same time.
	config := base.Config()
	config.MaxConns = claimers
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := newStore(t, pool, jobs.DefaultBackoff())

	type result struct {
		worker string
		ids    []string
		err    error
	}
	start := make(chan struct{})
	results := make(chan result, claimers)
	for i := range claimers {
		worker := fmt.Sprintf("claimer-%d", i)
		go func() {
			r := result{worker: worker}
			defer func() { results <- r }()
			<-start
			// An empty claim means every remaining queued job is locked by another
			// claimer's statement, which will take it. The checks below confirm that.
			for {
				claimed, err := s.Claim(t.Context(), store.ClaimRequest{
					Queue: jobs.DefaultQueue, Limit: batch, WorkerID: worker, Lease: time.Minute,
				})
				if err != nil {
					r.err = err
					return
				}
				if len(claimed) == 0 {
					return
				}
				r.ids = append(r.ids, ids(claimed)...)
			}
		}()
	}
	close(start)

	claimedBy := make(map[string]string, jobCount)
	var counts []string
	for range claimers {
		r := <-results
		if r.err != nil {
			t.Errorf("%s: %v", r.worker, r.err)
		}
		counts = append(counts, fmt.Sprintf("%s=%d", r.worker, len(r.ids)))
		for _, id := range r.ids {
			if other, dup := claimedBy[id]; dup {
				t.Errorf("job %s claimed by both %s and %s", id, other, r.worker)
			}
			claimedBy[id] = r.worker
		}
	}
	slices.Sort(counts)
	t.Logf("claims per claimer: %s", strings.Join(counts, " "))
	if len(claimedBy) != jobCount {
		t.Fatalf("claimed %d distinct jobs, want %d", len(claimedBy), jobCount)
	}

	// Durable state must agree with what the claimers were told.
	var running, attemptRows, matched int
	if err := base.QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM jobs WHERE status = 'running' AND attempts = 1),
			(SELECT count(*) FROM job_attempts),
			(SELECT count(*) FROM jobs j JOIN job_attempts a
				ON a.job_id = j.id AND a.attempt_number = j.attempts AND a.lease_token = j.lease_token
				WHERE a.status = 'running' AND a.attempt_number = 1)`).Scan(&running, &attemptRows, &matched); err != nil {
		t.Fatal(err)
	}
	if running != jobCount || attemptRows != jobCount || matched != jobCount {
		t.Fatalf("running jobs=%d attempt rows=%d matching attempts=%d, want %d each",
			running, attemptRows, matched, jobCount)
	}
	rows, err := base.Query(t.Context(), "SELECT job_id::text, worker_id FROM job_attempts")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, worker string
		if err := rows.Scan(&id, &worker); err != nil {
			t.Fatal(err)
		}
		if claimedBy[id] != worker {
			t.Fatalf("attempt for job %s records worker %q, but %q received it", id, worker, claimedBy[id])
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestClaimTakesOnlyDueJobsBelowTheirLimit(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	due := enqueue(t, pool, jobSpec{})
	delayed := enqueue(t, pool, jobSpec{runAfter: "1 hour"})
	exhausted := enqueue(t, pool, jobSpec{maxAttempts: 1})
	// A queued job at its attempt limit should not exist, but the claim still guards
	// against it. Only raw SQL can create one.
	exec(t, pool, "UPDATE jobs SET attempts = max_attempts WHERE id = $1", exhausted)

	if got := ids(claim(t, s, jobs.DefaultQueue, 10)); !slices.Equal(got, []string{due}) {
		t.Fatalf("first claim = %v, want only the due job %s", got, due)
	}
	// PostgreSQL's clock decides when a job is due.
	exec(t, pool, "UPDATE jobs SET next_run_at = clock_timestamp() - interval '1 second' WHERE id = $1", delayed)
	if got := ids(claim(t, s, jobs.DefaultQueue, 10)); !slices.Equal(got, []string{delayed}) {
		t.Fatalf("claim after the delay = %v, want %s", got, delayed)
	}
	if got := claim(t, s, jobs.DefaultQueue, 10); len(got) != 0 {
		t.Fatalf("claimed the exhausted job: %v", ids(got))
	}
}

func TestClaimHonorsPriorityThenDueTimeWithinOneQueue(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	low := enqueue(t, pool, jobSpec{queue: "email", priority: 0, runAfter: "-3 seconds"})
	highLater := enqueue(t, pool, jobSpec{queue: "email", priority: 5, runAfter: "-1 second"})
	highEarlier := enqueue(t, pool, jobSpec{queue: "email", priority: 5, runAfter: "-2 seconds"})
	otherQueue := enqueue(t, pool, jobSpec{queue: "reports", priority: 10, runAfter: "-3 seconds"})

	if got := ids(claim(t, s, "email", 2)); !slices.Equal(got, []string{highEarlier, highLater}) {
		t.Fatalf("first batch = %v, want the priority-5 jobs earliest first %v", got, []string{highEarlier, highLater})
	}
	if got := ids(claim(t, s, "email", 10)); !slices.Equal(got, []string{low}) {
		t.Fatalf("second batch = %v, want %s", got, low)
	}
	if got := claim(t, s, "email", 10); len(got) != 0 {
		t.Fatalf("email claim took jobs from another queue: %v", ids(got))
	}
	if got := ids(claim(t, s, "reports", 10)); !slices.Equal(got, []string{otherQueue}) {
		t.Fatalf("reports claim = %v, want %s", got, otherQueue)
	}
}

func TestClaimRecordsAttemptAndLease(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	id := enqueue(t, pool, jobSpec{maxAttempts: 4})
	job := claimOne(t, s, jobs.DefaultQueue)
	if job.JobID != id || job.Attempt != 1 || job.MaxAttempts != 4 || job.Kind != "numbers.aggregate" ||
		string(job.Payload) != `{"numbers":[1,2,3]}` {
		t.Fatalf("claimed job = %+v", job)
	}
	var leaseSeconds float64
	if err := pool.QueryRow(t.Context(), `SELECT extract(epoch FROM lease_expires_at - updated_at)
		FROM jobs WHERE id = $1`, id).Scan(&leaseSeconds); err != nil {
		t.Fatal(err)
	}
	if leaseSeconds < 59.9 || leaseSeconds > 60.1 {
		t.Fatalf("lease lasts %.3f s after the claim, want 60", leaseSeconds)
	}
	attempts := loadAttempts(t, pool, id)
	if len(attempts) != 1 || attempts[0].status != "running" || attempts[0].token != job.Token ||
		attempts[0].generation != 1 || attempts[0].finished {
		t.Fatalf("attempt rows = %+v", attempts)
	}
}

func TestCompleteRecordsResultOnce(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	id := enqueue(t, pool, jobSpec{})
	job := claimOne(t, s, jobs.DefaultQueue)
	if err := s.Complete(t.Context(), job.Lease, []byte(`{"sum":6}`)); err != nil {
		t.Fatal(err)
	}
	row := loadJob(t, pool, id)
	var result string
	if err := pool.QueryRow(t.Context(), "SELECT result::text FROM jobs WHERE id = $1", id).Scan(&result); err != nil {
		t.Fatal(err)
	}
	if row.status != "succeeded" || !row.finished || row.hasLease || result != `{"sum":6}` {
		t.Fatalf("job after completion = %+v, result %s", row, result)
	}
	if a := loadAttempts(t, pool, id); len(a) != 1 || a[0].status != "succeeded" || !a[0].finished || a[0].class != "" {
		t.Fatalf("attempts after completion = %+v", a)
	}

	// A repeated or late call from the same worker cannot change a finished job.
	before := snapshot(t, pool, id)
	if err := s.Complete(t.Context(), job.Lease, []byte(`{"sum":7}`)); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("second Complete error = %v, want ErrLeaseLost", err)
	}
	if _, err := s.Fail(t.Context(), job.Lease, store.Failure{Class: jobs.ErrorPermanent}); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("Fail after Complete error = %v, want ErrLeaseLost", err)
	}
	if after := snapshot(t, pool, id); after != before {
		t.Fatalf("rejected calls changed the job:\nbefore %s\nafter  %s", before, after)
	}
}

func TestFinalizationRequiresCurrentUnexpiredLease(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	id := enqueue(t, pool, jobSpec{})
	job := claimOne(t, s, jobs.DefaultQueue)

	requireLeaseLost := func(t *testing.T, lease store.Lease) {
		t.Helper()
		before := snapshot(t, pool, id)
		if err := s.Complete(t.Context(), lease, []byte(`{}`)); !errors.Is(err, store.ErrLeaseLost) {
			t.Fatalf("Complete error = %v, want ErrLeaseLost", err)
		}
		for _, class := range []jobs.ErrorClass{jobs.ErrorRetryable, jobs.ErrorPermanent} {
			if _, err := s.Fail(t.Context(), lease, store.Failure{Class: class}); !errors.Is(err, store.ErrLeaseLost) {
				t.Fatalf("Fail(%s) error = %v, want ErrLeaseLost", class, err)
			}
		}
		if after := snapshot(t, pool, id); after != before {
			t.Fatalf("rejected finalization changed the job:\nbefore %s\nafter  %s", before, after)
		}
	}

	t.Run("wrong token", func(t *testing.T) {
		requireLeaseLost(t, store.Lease{JobID: job.JobID, Token: "00000000-0000-4000-8000-0000000000ff"})
	})
	t.Run("unknown job", func(t *testing.T) {
		requireLeaseLost(t, store.Lease{JobID: "00000000-0000-4000-8000-0000000000fe", Token: job.Token})
	})
	t.Run("right token after expiry", func(t *testing.T) {
		// Expire the lease on PostgreSQL's clock instead of sleeping past it.
		exec(t, pool, "UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 millisecond' WHERE id = $1", id)
		requireLeaseLost(t, job.Lease)
	})
}

func TestRetryableFailuresStopAtMaxAttempts(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	id := enqueue(t, pool, jobSpec{maxAttempts: 2})

	first := claimOne(t, s, jobs.DefaultQueue)
	status, err := s.Fail(t.Context(), first.Lease, store.Failure{
		Class: jobs.ErrorRetryable, Code: "timeout", Summary: "upstream timed out",
	})
	if err != nil || status != jobs.StatusQueued {
		t.Fatalf("first Fail = %q, %v; want queued", status, err)
	}
	row := loadJob(t, pool, id)
	if row.status != "queued" || row.attempts != 1 || row.generation != 2 || row.hasLease || row.finished ||
		!row.due || row.lastError != "upstream timed out" {
		t.Fatalf("job after a retryable failure = %+v", row)
	}

	second := claimOne(t, s, jobs.DefaultQueue)
	if second.JobID != id || second.Attempt != 2 || second.Token == first.Token {
		t.Fatalf("retry claim = %+v, first token %s", second, first.Token)
	}
	// The first attempt's token cannot finalize the second attempt.
	if err := s.Complete(t.Context(), first.Lease, nil); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("stale token Complete error = %v, want ErrLeaseLost", err)
	}
	status, err = s.Fail(t.Context(), second.Lease, store.Failure{Class: jobs.ErrorRetryable, Summary: "still timing out"})
	if err != nil || status != jobs.StatusDead {
		t.Fatalf("final Fail = %q, %v; want dead", status, err)
	}
	row = loadJob(t, pool, id)
	if row.status != "dead" || row.attempts != 2 || row.generation != 2 || !row.finished || row.hasLease ||
		row.lastError != "still timing out" {
		t.Fatalf("job after exhausting attempts = %+v", row)
	}
	attempts := loadAttempts(t, pool, id)
	want := []attemptRow{
		{number: 1, generation: 1, status: "failed", class: "retryable", code: "timeout", token: first.Token, summary: "upstream timed out", finished: true},
		{number: 2, generation: 2, status: "failed", class: "retryable", token: second.Token, summary: "still timing out", finished: true},
	}
	if !slices.Equal(attempts, want) {
		t.Fatalf("attempts = %+v\nwant %+v", attempts, want)
	}
	if got := claim(t, s, jobs.DefaultQueue, 10); len(got) != 0 {
		t.Fatalf("dead job was claimed again: %v", ids(got))
	}
}

func TestPermanentFailureKillsJobAtOnce(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	id := enqueue(t, pool, jobSpec{maxAttempts: 5})
	job := claimOne(t, s, jobs.DefaultQueue)
	status, err := s.Fail(t.Context(), job.Lease, store.Failure{Class: jobs.ErrorPermanent, Code: "bad_input", Summary: "numbers must be integers"})
	if err != nil || status != jobs.StatusDead {
		t.Fatalf("Fail = %q, %v; want dead", status, err)
	}
	row := loadJob(t, pool, id)
	if row.status != "dead" || row.attempts != 1 || !row.finished {
		t.Fatalf("job after a permanent failure = %+v", row)
	}
	if a := loadAttempts(t, pool, id); len(a) != 1 || a[0].status != "failed" || a[0].class != "permanent" || a[0].code != "bad_input" {
		t.Fatalf("attempts = %+v", a)
	}
	if got := claim(t, s, jobs.DefaultQueue, 10); len(got) != 0 {
		t.Fatalf("dead job was claimed again: %v", ids(got))
	}
}

func TestRetryWaitsForPersistedBackoff(t *testing.T) {
	pool := newDatabase(t, true)
	// After one attempt the ceiling is min(4h, 1h × 2^1) = 2h, and a draw of 0.5
	// gives a 1h delay.
	s := newStore(t, pool, jobs.Backoff{Base: time.Hour, Cap: 4 * time.Hour, Random: func() float64 { return 0.5 }})
	id := enqueue(t, pool, jobSpec{})
	job := claimOne(t, s, jobs.DefaultQueue)
	if _, err := s.Fail(t.Context(), job.Lease, store.Failure{Class: jobs.ErrorRetryable}); err != nil {
		t.Fatal(err)
	}
	var delaySeconds float64
	if err := pool.QueryRow(t.Context(), `SELECT extract(epoch FROM next_run_at - updated_at)
		FROM jobs WHERE id = $1`, id).Scan(&delaySeconds); err != nil {
		t.Fatal(err)
	}
	if delaySeconds < 3599.9 || delaySeconds > 3600.1 {
		t.Fatalf("retry scheduled %.3f s after the failure, want 3600", delaySeconds)
	}
	if got := claim(t, s, jobs.DefaultQueue, 10); len(got) != 0 {
		t.Fatalf("retry was claimed before its backoff elapsed: %v", ids(got))
	}
}

func TestFailureTextIsCleanedAndBounded(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	id := enqueue(t, pool, jobSpec{})
	job := claimOne(t, s, jobs.DefaultQueue)
	// 6,000 bytes of two-byte characters, a NUL, and invalid UTF-8 would each make
	// PostgreSQL reject the failure if stored unchanged.
	summary := "bad\x00byte \xff " + strings.Repeat("é", 3000)
	code := strings.Repeat("c", 500)
	if _, err := s.Fail(t.Context(), job.Lease, store.Failure{Class: jobs.ErrorRetryable, Code: code, Summary: summary}); err != nil {
		t.Fatal(err)
	}
	a := loadAttempts(t, pool, id)
	if len(a) != 1 {
		t.Fatalf("attempt rows = %+v", a)
	}
	stored := a[0].summary
	if len(stored) > jobs.MaxErrorSummaryBytes || !utf8.ValidString(stored) || !strings.HasPrefix(stored, "badbyte � ") {
		t.Fatalf("stored summary: %d bytes, valid UTF-8 %v, prefix %q", len(stored), utf8.ValidString(stored), stored[:min(16, len(stored))])
	}
	if len(a[0].code) != jobs.MaxErrorCodeBytes {
		t.Fatalf("stored code is %d bytes, want %d", len(a[0].code), jobs.MaxErrorCodeBytes)
	}
	if row := loadJob(t, pool, id); row.lastError != stored {
		t.Fatal("jobs.last_error differs from the attempt's error summary")
	}
}

func TestFinalizationFailureRollsBackBothRows(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	// Failpoint: every attempt update fails. Each finalization updates the job row
	// first, so this forces a failure after the job half has been written.
	exec(t, pool, `CREATE FUNCTION fail_attempt_update() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected finalization failure'; END $$`)
	exec(t, pool, `CREATE TRIGGER failpoint BEFORE UPDATE ON job_attempts
		FOR EACH ROW EXECUTE FUNCTION fail_attempt_update()`)

	finalizers := []struct {
		name string
		run  func(store.Lease) error
	}{
		{"complete", func(l store.Lease) error { return s.Complete(context.Background(), l, []byte(`{}`)) }},
		{"retryable failure", func(l store.Lease) error {
			_, err := s.Fail(context.Background(), l, store.Failure{Class: jobs.ErrorRetryable})
			return err
		}},
		{"permanent failure", func(l store.Lease) error {
			_, err := s.Fail(context.Background(), l, store.Failure{Class: jobs.ErrorPermanent})
			return err
		}},
	}
	claimed := make([]store.ClaimedJob, len(finalizers))
	for i, f := range finalizers {
		enqueue(t, pool, jobSpec{queue: f.name})
		claimed[i] = claimOne(t, s, f.name)
		before := snapshot(t, pool, claimed[i].JobID)
		err := f.run(claimed[i].Lease)
		requirePGError(t, err, "P0001") // raise_exception from the failpoint
		if errors.Is(err, store.ErrLeaseLost) {
			t.Fatalf("%s: an injected failure was reported as a lost lease", f.name)
		}
		if after := snapshot(t, pool, claimed[i].JobID); after != before {
			t.Fatalf("%s: failed finalization left a partial outcome:\nbefore %s\nafter  %s", f.name, before, after)
		}
	}

	// With the failpoint removed, the same leases still finalize: the rollback
	// left each job running under its original lease.
	exec(t, pool, "DROP TRIGGER failpoint ON job_attempts")
	for i, f := range finalizers {
		if err := f.run(claimed[i].Lease); err != nil {
			t.Fatalf("%s after removing the failpoint: %v", f.name, err)
		}
	}
}

func TestIllegalTransitionsAreRejectedInSQL(t *testing.T) {
	pool := newDatabase(t, true)
	// Each illegal statement satisfies every CHECK constraint, so the error must
	// come from the transition trigger. requireConstraint checks that.
	jobTests := []struct {
		name, illegal string
		path          []string
	}{
		{"queued to succeeded", `status = 'succeeded', attempts = 1, finished_at = clock_timestamp()`, nil},
		{"queued to dead", `status = 'dead', attempts = 1, finished_at = clock_timestamp()`, nil},
		{"running to cancelled", `status = 'cancelled', lease_token = NULL, lease_expires_at = NULL,
			finished_at = clock_timestamp()`, []string{setRunning}},
		{"succeeded to queued", `status = 'queued', finished_at = NULL`, []string{setRunning, setSucceeded}},
		{"succeeded to dead", `status = 'dead'`, []string{setRunning, setSucceeded}},
		{"dead to queued", `status = 'queued', finished_at = NULL`, []string{setRunning, setDead}},
		{"dead to running", `status = 'running', finished_at = NULL, lease_token = gen_random_uuid(),
			lease_expires_at = clock_timestamp() + interval '1 minute'`, []string{setRunning, setDead}},
		{"cancelled to queued", `status = 'queued', finished_at = NULL`, []string{setCancelled}},
		{"cancelled to running", `status = 'running', attempts = 1, finished_at = NULL,
			lease_token = gen_random_uuid(), lease_expires_at = clock_timestamp() + interval '1 minute'`, []string{setCancelled}},
	}
	for _, tt := range jobTests {
		t.Run("job "+tt.name, func(t *testing.T) {
			tx := begin(t, pool)
			insertJob(t, tx, jobID)
			for _, set := range tt.path {
				if err := setJob(t, tx, set); err != nil {
					t.Fatalf("legal step %s: %v", set, err)
				}
			}
			requireConstraint(t, setJob(t, tx, tt.illegal), "23514", "jobs_status_transition")
		})
	}
	t.Run("job inserted as running", func(t *testing.T) {
		tx := begin(t, pool)
		_, err := tx.Exec(t.Context(), `INSERT INTO jobs (id, kind, payload, request_fingerprint, fingerprint_version,
			status, attempts, lease_token, lease_expires_at)
			VALUES ($1, 'numbers.aggregate', '{}', $2, 1, 'running', 1, $3, clock_timestamp() + interval '1 minute')`,
			jobID, make([]byte, 32), leaseToken)
		requireConstraint(t, err, "23514", "jobs_status_transition")
	})

	const finishAttempt = `UPDATE job_attempts SET status = $1, finished_at = clock_timestamp(),
		error_class = CASE WHEN $1 = 'succeeded' THEN NULL ELSE 'retryable' END WHERE job_id = $2`
	attemptTests := []struct{ from, to string }{
		{"succeeded", "failed"},
		{"failed", "succeeded"},
		{"lease_expired", "failed"},
		{"timed_out", "lease_expired"},
	}
	for _, tt := range attemptTests {
		t.Run("attempt "+tt.from+" to "+tt.to, func(t *testing.T) {
			tx := begin(t, pool)
			insertJob(t, tx, jobID)
			insertAttempt(t, tx)
			if _, err := tx.Exec(t.Context(), finishAttempt, tt.from, jobID); err != nil {
				t.Fatalf("legal step to %s: %v", tt.from, err)
			}
			_, err := tx.Exec(t.Context(), finishAttempt, tt.to, jobID)
			requireConstraint(t, err, "23514", "job_attempts_status_transition")
		})
	}
	t.Run("attempt finished back to running", func(t *testing.T) {
		tx := begin(t, pool)
		insertJob(t, tx, jobID)
		insertAttempt(t, tx)
		if _, err := tx.Exec(t.Context(), finishAttempt, "succeeded", jobID); err != nil {
			t.Fatal(err)
		}
		_, err := tx.Exec(t.Context(), `UPDATE job_attempts SET status = 'running', finished_at = NULL WHERE job_id = $1`, jobID)
		requireConstraint(t, err, "23514", "job_attempts_status_transition")
	})
	t.Run("attempt inserted as finished", func(t *testing.T) {
		tx := begin(t, pool)
		insertJob(t, tx, jobID)
		_, err := tx.Exec(t.Context(), `INSERT INTO job_attempts
			(job_id, attempt_number, scheduling_generation, lease_token, worker_id, status, finished_at)
			VALUES ($1, 1, 1, $2, 'test-worker', 'succeeded', clock_timestamp())`, jobID, leaseToken)
		requireConstraint(t, err, "23514", "job_attempts_status_transition")
	})
}
