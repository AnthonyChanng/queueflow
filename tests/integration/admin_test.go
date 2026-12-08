//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

// kill claims the job at the front of the queue and fails it permanently.
func kill(t *testing.T, s *store.Store, queue string) string {
	t.Helper()
	job := claimOne(t, s, queue)
	status, err := s.Fail(t.Context(), job.Lease, store.Failure{Class: jobs.ErrorPermanent, Summary: "bad input"})
	if err != nil || status != jobs.StatusDead {
		t.Fatalf("Fail = %q, %v; want dead", status, err)
	}
	return job.JobID
}

func TestStatsCountsJobsByQueueAndState(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)

	empty, err := s.Stats(t.Context())
	if err != nil || len(empty) != 0 {
		t.Fatalf("Stats on an empty table = %v, %v; want no queues", empty, err)
	}

	// Priority 9 puts each of these at the front, so the claim that follows takes it.
	enqueue(t, pool, jobSpec{priority: 9})
	succeeded := claimOne(t, s, jobs.DefaultQueue)
	if err := s.Complete(t.Context(), succeeded.Lease, nil); err != nil {
		t.Fatal(err)
	}
	enqueue(t, pool, jobSpec{priority: 9})
	kill(t, s, jobs.DefaultQueue)
	enqueue(t, pool, jobSpec{priority: 9})
	claimOne(t, s, jobs.DefaultQueue) // left running
	if err := s.Cancel(t.Context(), enqueue(t, pool, jobSpec{})); err != nil {
		t.Fatal(err)
	}
	enqueue(t, pool, jobSpec{runAfter: "-5 seconds"}) // due, and the oldest
	enqueue(t, pool, jobSpec{})                       // due
	enqueue(t, pool, jobSpec{runAfter: "1 hour"})     // queued, not due
	enqueue(t, pool, jobSpec{queue: "mail", runAfter: "1 hour"})

	stats, err := s.Stats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(stats) != 2 || stats[0].Queue != "default" || stats[1].Queue != "mail" {
		t.Fatalf("queues = %+v, want default then mail", stats)
	}
	d := stats[0]
	if d.Queued != 3 || d.Due != 2 || d.Running != 1 || d.Succeeded != 1 || d.Dead != 1 || d.Cancelled != 1 {
		t.Fatalf("default = %+v, want 3 queued (2 due), 1 running, 1 succeeded, 1 dead, 1 cancelled", d)
	}
	if d.OldestDue == nil || *d.OldestDue < 5*time.Second || *d.OldestDue > time.Minute {
		t.Fatalf("oldest due = %v, want a little over 5s", d.OldestDue)
	}
	m := stats[1]
	if m.Queued != 1 || m.Due != 0 || m.OldestDue != nil {
		t.Fatalf("mail = %+v, want 1 queued, none due, and no oldest due age", m)
	}
}

func TestCancelStopsAQueuedJobFromRunning(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, jobs.Backoff{Base: time.Hour, Cap: time.Hour, Random: func() float64 { return 0.99 }})

	fresh := enqueue(t, pool, jobSpec{})
	if err := s.Cancel(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	if got := loadJob(t, pool, fresh); got.status != "cancelled" || !got.finished || got.hasLease || got.attempts != 0 {
		t.Fatalf("cancelled job = %+v", got)
	}
	if claimed := claim(t, s, jobs.DefaultQueue, 10); len(claimed) != 0 {
		t.Fatalf("a cancelled job was claimed: %v", ids(claimed))
	}

	// A job waiting out its backoff after a failed attempt is queued too.
	waiting := enqueue(t, pool, jobSpec{})
	job := claimOne(t, s, jobs.DefaultQueue)
	if status, err := s.Fail(t.Context(), job.Lease, store.Failure{Class: jobs.ErrorRetryable, Summary: "try later"}); err != nil || status != jobs.StatusQueued {
		t.Fatalf("Fail = %q, %v; want queued", status, err)
	}
	if err := s.Cancel(t.Context(), waiting); err != nil {
		t.Fatal(err)
	}
	if got := loadJob(t, pool, waiting); got.status != "cancelled" || got.attempts != 1 || got.lastError != "try later" {
		t.Fatalf("cancelled retry = %+v; its failed attempt should stay on record", got)
	}
	if attempts := loadAttempts(t, pool, waiting); len(attempts) != 1 || attempts[0].status != "failed" {
		t.Fatalf("attempts = %+v, want the one failed attempt", attempts)
	}
}

func TestCancelRefusesAJobThatIsNotQueued(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)

	enqueue(t, pool, jobSpec{})
	running := claimOne(t, s, jobs.DefaultQueue)
	enqueue(t, pool, jobSpec{})
	done := claimOne(t, s, jobs.DefaultQueue)
	if err := s.Complete(t.Context(), done.Lease, nil); err != nil {
		t.Fatal(err)
	}
	enqueue(t, pool, jobSpec{})
	dead := kill(t, s, jobs.DefaultQueue)
	cancelled := enqueue(t, pool, jobSpec{})
	if err := s.Cancel(t.Context(), cancelled); err != nil {
		t.Fatal(err)
	}

	for status, id := range map[string]string{
		"running": running.JobID, "succeeded": done.JobID, "dead": dead, "cancelled": cancelled,
	} {
		before := snapshot(t, pool, id)
		err := s.Cancel(t.Context(), id)
		if !errors.Is(err, store.ErrNotCancellable) || !strings.Contains(err.Error(), "is "+status) {
			t.Errorf("Cancel of a %s job = %v, want ErrNotCancellable naming the status", status, err)
		}
		if after := snapshot(t, pool, id); after != before {
			t.Errorf("a refused cancel changed the %s job:\nbefore %s\nafter  %s", status, before, after)
		}
	}
	// The running job's worker is unaffected: its lease still finalizes.
	if err := s.Complete(t.Context(), running.Lease, nil); err != nil {
		t.Fatalf("Complete after a refused cancel: %v", err)
	}

	for _, id := range []string{otherJobID, "not-a-uuid", ""} {
		if err := s.Cancel(t.Context(), id); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Cancel(%q) = %v, want ErrNotFound", id, err)
		}
	}
}

// A job is claimed or cancelled, never both, and each caller is told which.
func TestCancelAndClaimNeverBothWin(t *testing.T) {
	const jobCount, claimers = 300, 4
	base := newDatabase(t, true)
	pool := widePool(t, base, 12)
	s := newStore(t, pool, immediateRetry)
	all := make([]string, jobCount)
	for i := range all {
		all[i] = enqueue(t, pool, jobSpec{})
	}

	var mu sync.Mutex
	claimed := map[string]bool{}
	cancelled := map[string]bool{}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range claimers {
		wg.Go(func() {
			<-start
			for {
				batch, err := s.Claim(context.Background(), store.ClaimRequest{
					Queue: jobs.DefaultQueue, Limit: 7, WorkerID: testWorker, Lease: time.Minute,
				})
				if err != nil {
					t.Error(err)
					return
				}
				if len(batch) == 0 {
					return
				}
				mu.Lock()
				for _, job := range batch {
					claimed[job.JobID] = true
				}
				mu.Unlock()
			}
		})
	}
	// Cancel from the back of the queue while the claimers work from the front, so
	// the two meet in the middle.
	for w := range claimers {
		wg.Go(func() {
			<-start
			for i := jobCount - 1 - w; i >= 0; i -= claimers {
				err := s.Cancel(context.Background(), all[i])
				switch {
				case err == nil:
					mu.Lock()
					cancelled[all[i]] = true
					mu.Unlock()
				case !errors.Is(err, store.ErrNotCancellable):
					t.Error(err)
				}
			}
		})
	}
	close(start)
	wg.Wait()

	if len(claimed)+len(cancelled) != jobCount {
		t.Fatalf("%d claimed + %d cancelled, want %d in all", len(claimed), len(cancelled), jobCount)
	}
	if len(claimed) == 0 || len(cancelled) == 0 {
		t.Fatalf("%d claimed and %d cancelled: the two never competed", len(claimed), len(cancelled))
	}
	for _, id := range all {
		got := loadJob(t, pool, id)
		attempts := loadAttempts(t, pool, id)
		switch {
		case claimed[id] && cancelled[id]:
			t.Errorf("job %s was both claimed and cancelled", id)
		case cancelled[id] && (got.status != "cancelled" || got.attempts != 0 || len(attempts) != 0):
			t.Errorf("cancelled job %s = %+v with %d attempts", id, got, len(attempts))
		case claimed[id] && (got.status != "running" || got.attempts != 1 || len(attempts) != 1):
			t.Errorf("claimed job %s = %+v with %d attempts", id, got, len(attempts))
		}
	}
	t.Logf("%d claimed, %d cancelled", len(claimed), len(cancelled))
}

type copiedJob struct {
	queue, kind, payload, status string
	priority, attempts, max      int
	key, retryOf                 *string
}

func loadCopy(t *testing.T, pool *pgxpool.Pool, id string) copiedJob {
	t.Helper()
	var c copiedJob
	err := pool.QueryRow(t.Context(), `
		SELECT queue, kind, payload::text, status, priority, attempts, max_attempts, idempotency_key, retry_of::text
		FROM jobs WHERE id = $1`, id).Scan(&c.queue, &c.kind, &c.payload, &c.status, &c.priority,
		&c.attempts, &c.max, &c.key, &c.retryOf)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestRetryRunsADeadJobAgainAsALinkedCopy(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	two := 2
	sub := jobs.Submission{
		Queue: "mail", Kind: "numbers.aggregate", Priority: 5, MaxAttempts: &two, IdempotencyKey: "order-17",
		// Unusual spacing: the copy must hold the payload exactly as submitted.
		Payload: json.RawMessage(`{ "numbers" : [1,  2, 3] }`),
	}
	first, err := s.Enqueue(t.Context(), sub)
	if err != nil {
		t.Fatal(err)
	}
	source := kill(t, s, "mail")
	if source != first.JobID {
		t.Fatalf("killed %s, want %s", source, first.JobID)
	}
	before := snapshot(t, pool, source)

	retried, err := s.Retry(t.Context(), source)
	if err != nil || retried.Existing || retried.JobID == source {
		t.Fatalf("Retry = %+v, %v; want a new job", retried, err)
	}
	got := loadCopy(t, pool, retried.JobID)
	if got.queue != "mail" || got.kind != "numbers.aggregate" || got.payload != string(sub.Payload) ||
		got.priority != 5 || got.max != 2 || got.status != "queued" || got.attempts != 0 {
		t.Fatalf("copy = %+v", got)
	}
	if got.key != nil {
		t.Fatalf("the copy took the idempotency key %q; the source must keep it", *got.key)
	}
	if got.retryOf == nil || *got.retryOf != source {
		t.Fatalf("copy.retry_of = %v, want %s", got.retryOf, source)
	}
	if after := snapshot(t, pool, source); after != before {
		t.Fatalf("Retry changed the source job:\nbefore %s\nafter  %s", before, after)
	}

	// The link is visible from both ends.
	sourceView, err := s.GetJob(t.Context(), source)
	if err != nil || sourceView.RetriedAs == nil || *sourceView.RetriedAs != retried.JobID || sourceView.RetryOf != nil {
		t.Fatalf("source view = %+v, %v", sourceView, err)
	}
	copyView, err := s.GetJob(t.Context(), retried.JobID)
	if err != nil || copyView.RetryOf == nil || *copyView.RetryOf != source || copyView.RetriedAs != nil {
		t.Fatalf("copy view = %+v, %v", copyView, err)
	}

	// Asking again returns the same copy and adds nothing.
	again, err := s.Retry(t.Context(), source)
	if err != nil || !again.Existing || again.JobID != retried.JobID {
		t.Fatalf("second Retry = %+v, %v; want the first copy, marked existing", again, err)
	}
	if n := countJobs(t, pool); n != 2 {
		t.Fatalf("%d jobs, want 2", n)
	}
	// The source still answers for its key.
	resubmitted, err := s.Enqueue(t.Context(), sub)
	if err != nil || !resubmitted.Existing || resubmitted.JobID != source {
		t.Fatalf("resubmitting with the key = %+v, %v; want the source job", resubmitted, err)
	}

	// The copy is an ordinary job. When it dies too, it can be retried in turn.
	if killed := kill(t, s, "mail"); killed != retried.JobID {
		t.Fatalf("the claim took %s, want the copy %s", killed, retried.JobID)
	}
	third, err := s.Retry(t.Context(), retried.JobID)
	if err != nil || third.Existing || third.JobID == retried.JobID || third.JobID == source {
		t.Fatalf("Retry of the copy = %+v, %v; want a third job", third, err)
	}
}

func TestRetryAcceptsOnlyDeadAndCancelledJobs(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)

	cancelled := enqueue(t, pool, jobSpec{})
	if err := s.Cancel(t.Context(), cancelled); err != nil {
		t.Fatal(err)
	}
	if retried, err := s.Retry(t.Context(), cancelled); err != nil || retried.Existing {
		t.Fatalf("Retry of a cancelled job = %+v, %v; want a new job", retried, err)
	}
	if got := claimOne(t, s, jobs.DefaultQueue); got.Attempt != 1 {
		t.Fatalf("the copy's first claim is attempt %d, want 1", got.Attempt)
	}

	enqueue(t, pool, jobSpec{priority: 9})
	done := claimOne(t, s, jobs.DefaultQueue)
	if err := s.Complete(t.Context(), done.Lease, nil); err != nil {
		t.Fatal(err)
	}
	enqueue(t, pool, jobSpec{priority: 9})
	running := claimOne(t, s, jobs.DefaultQueue)
	queued := enqueue(t, pool, jobSpec{})
	total := countJobs(t, pool)

	for status, id := range map[string]string{"queued": queued, "running": running.JobID, "succeeded": done.JobID} {
		_, err := s.Retry(t.Context(), id)
		if !errors.Is(err, store.ErrNotRetryable) || !strings.Contains(err.Error(), "is "+status) {
			t.Errorf("Retry of a %s job = %v, want ErrNotRetryable naming the status", status, err)
		}
	}
	for _, id := range []string{otherJobID, "not-a-uuid"} {
		if _, err := s.Retry(t.Context(), id); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Retry(%q) = %v, want ErrNotFound", id, err)
		}
	}
	if n := countJobs(t, pool); n != total {
		t.Fatalf("refused retries added %d jobs", n-total)
	}
}

func TestConcurrentRetriesCreateOneCopy(t *testing.T) {
	const callers = 16
	base := newDatabase(t, true)
	pool := widePool(t, base, callers)
	s := newStore(t, pool, immediateRetry)
	enqueue(t, pool, jobSpec{})
	source := kill(t, s, jobs.DefaultQueue)

	results := make([]store.Enqueued, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range callers {
		wg.Go(func() {
			<-start
			results[i], errs[i] = s.Retry(context.Background(), source)
		})
	}
	close(start)
	wg.Wait()

	created := 0
	for i, r := range results {
		if errs[i] != nil {
			t.Fatalf("caller %d: %v", i, errs[i])
		}
		if r.JobID != results[0].JobID {
			t.Fatalf("caller %d got job %s, caller 0 got %s", i, r.JobID, results[0].JobID)
		}
		if !r.Existing {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("%d callers were told they created the copy, want 1", created)
	}
	if n := countJobs(t, pool); n != 2 {
		t.Fatalf("%d jobs, want the source and one copy", n)
	}
}

func TestRetryNotifiesListeningWorkers(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 4)
	s := newStore(t, pool, immediateRetry, store.WithNotify())
	enqueue(t, pool, jobSpec{queue: "mail"})
	source := kill(t, s, "mail")

	listener, err := s.Listen(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if _, err := s.Retry(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if queue, err := listener.Wait(ctx); err != nil || queue != "mail" {
		t.Fatalf("notification = %q, %v; want one for queue mail", queue, err)
	}

	// The second call adds no job, so it must not wake anyone.
	if _, err := s.Retry(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	quiet, cancelQuiet := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancelQuiet()
	if queue, err := listener.Wait(quiet); err == nil {
		t.Fatalf("a retry that added nothing sent a notification for %q", queue)
	}
}

func TestClaimReportsHowLongTheJobWaited(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)

	enqueue(t, pool, jobSpec{runAfter: "-3 seconds"})
	if waited := claimOne(t, s, jobs.DefaultQueue).Waited; waited < 3*time.Second || waited > 30*time.Second {
		t.Fatalf("a job due 3s ago waited %s", waited)
	}
	enqueue(t, pool, jobSpec{})
	if waited := claimOne(t, s, jobs.DefaultQueue).Waited; waited < 0 || waited > 2*time.Second {
		t.Fatalf("a job claimed at once waited %s", waited)
	}
}
