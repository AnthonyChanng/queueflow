//go:build integration

package integration_test

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

func submission(key string) jobs.Submission {
	return jobs.Submission{
		Kind: "numbers.aggregate", Payload: json.RawMessage(`{"numbers":[1,2,3]}`), IdempotencyKey: key,
	}
}

func countJobs(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM jobs").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestEnqueueStoresTheSubmission(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	five := 5
	runAt := time.Date(2031, 6, 7, 8, 9, 10, 123456789, time.UTC)
	got, err := s.Enqueue(t.Context(), jobs.Submission{
		Queue: "email", Kind: "email.send", Payload: json.RawMessage(`{"to": "a@example.com", "n": 1.50}`),
		Priority: 7, RunAt: runAt, MaxAttempts: &five,
	})
	if err != nil || got.Existing {
		t.Fatalf("Enqueue = %+v, %v", got, err)
	}
	var queue, kind, payload, status string
	var priority, maxAttempts, attempts, version int
	var stored time.Time
	var key *string
	var fingerprint []byte
	if err := pool.QueryRow(t.Context(), `SELECT queue, kind, payload::text, status, priority, max_attempts,
		attempts, next_run_at, idempotency_key, request_fingerprint, fingerprint_version FROM jobs WHERE id = $1`,
		got.JobID).Scan(&queue, &kind, &payload, &status, &priority, &maxAttempts, &attempts, &stored, &key,
		&fingerprint, &version); err != nil {
		t.Fatal(err)
	}
	// The payload keeps its original spelling, including whitespace and 1.50.
	if queue != "email" || kind != "email.send" || payload != `{"to": "a@example.com", "n": 1.50}` ||
		status != "queued" || priority != 7 || maxAttempts != 5 || attempts != 0 || key != nil ||
		len(fingerprint) != 32 || version != jobs.FingerprintVersion {
		t.Fatalf("stored job: queue=%s kind=%s payload=%s status=%s priority=%d max=%d attempts=%d key=%v fp=%d bytes v%d",
			queue, kind, payload, status, priority, maxAttempts, attempts, key, len(fingerprint), version)
	}
	if !stored.Equal(runAt.Truncate(time.Microsecond)) {
		t.Fatalf("next_run_at = %s, want %s", stored, runAt.Truncate(time.Microsecond))
	}
	// The run_at is in the future, so the job is not claimable yet.
	if claimed := claim(t, s, "email", 10); len(claimed) != 0 {
		t.Fatalf("claimed a job scheduled for %s", runAt)
	}

	// Without RunAt the job is due at once.
	now, err := s.Enqueue(t.Context(), submission(""))
	if err != nil {
		t.Fatal(err)
	}
	if claimed := ids(claim(t, s, jobs.DefaultQueue, 10)); !slices.Equal(claimed, []string{now.JobID}) {
		t.Fatalf("claimed %v, want the job just enqueued %s", claimed, now.JobID)
	}
}

func TestEnqueueRejectsInvalidSubmissionWithoutWriting(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	bad := submission("")
	bad.Payload = json.RawMessage(`{"a":1,"a":2}`)
	if _, err := s.Enqueue(t.Context(), bad); !errors.Is(err, jobs.ErrInvalidPayload) {
		t.Fatalf("Enqueue error = %v, want %v", err, jobs.ErrInvalidPayload)
	}
	if n := countJobs(t, pool); n != 0 {
		t.Fatalf("an invalid submission wrote %d jobs", n)
	}
}

func TestConcurrentIdenticalSubmissionsCreateOneJob(t *testing.T) {
	const callers = 16
	base := newDatabase(t, true)
	config := base.Config()
	config.MaxConns = callers
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := newStore(t, pool, immediateRetry)

	type result struct {
		got store.Enqueued
		err error
	}
	start := make(chan struct{})
	results := make(chan result, callers)
	for range callers {
		go func() {
			<-start
			got, err := s.Enqueue(t.Context(), submission("order-42"))
			results <- result{got, err}
		}()
	}
	close(start)
	var firstID string
	created := 0
	for range callers {
		r := <-results
		if r.err != nil {
			t.Fatalf("Enqueue: %v", r.err)
		}
		if firstID == "" {
			firstID = r.got.JobID
		}
		if r.got.JobID != firstID {
			t.Fatalf("callers got different jobs: %s and %s", firstID, r.got.JobID)
		}
		if !r.got.Existing {
			created++
		}
	}
	if created != 1 || countJobs(t, base) != 1 {
		t.Fatalf("%d callers reported creating the job; %d jobs exist; want 1 and 1", created, countJobs(t, base))
	}
}

func TestIdempotencyKeyRules(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	first, err := s.Enqueue(t.Context(), submission("k"))
	if err != nil {
		t.Fatal(err)
	}
	before := snapshot(t, pool, first.JobID)

	t.Run("equal content in another spelling returns the job", func(t *testing.T) {
		retry := submission("k")
		retry.Payload = json.RawMessage(` { "numbers" : [ 1, 2, 3 ] } `)
		got, err := s.Enqueue(t.Context(), retry)
		if err != nil || got != (store.Enqueued{JobID: first.JobID, Existing: true}) {
			t.Fatalf("Enqueue = %+v, %v; want existing job %s", got, err, first.JobID)
		}
	})
	conflicts := map[string]func(*jobs.Submission){
		"different payload":         func(s *jobs.Submission) { s.Payload = json.RawMessage(`{"numbers":[4]}`) },
		"different number spelling": func(s *jobs.Submission) { s.Payload = json.RawMessage(`{"numbers":[1.0,2,3]}`) },
		"different kind":            func(s *jobs.Submission) { s.Kind = "numbers.sum" },
		"different priority":        func(s *jobs.Submission) { s.Priority = 1 },
		"explicit run_at":           func(s *jobs.Submission) { s.RunAt = time.Now().Add(time.Hour) },
	}
	for name, modify := range conflicts {
		t.Run(name+" conflicts", func(t *testing.T) {
			sub := submission("k")
			modify(&sub)
			if _, err := s.Enqueue(t.Context(), sub); !errors.Is(err, store.ErrIdempotencyConflict) {
				t.Fatalf("Enqueue error = %v, want ErrIdempotencyConflict", err)
			}
		})
	}
	if after := snapshot(t, pool, first.JobID); after != before {
		t.Fatalf("replays and conflicts changed the original job:\nbefore %s\nafter  %s", before, after)
	}

	t.Run("same key in another queue is another job", func(t *testing.T) {
		other := submission("k")
		other.Queue = "reports"
		got, err := s.Enqueue(t.Context(), other)
		if err != nil || got.Existing || got.JobID == first.JobID {
			t.Fatalf("Enqueue in another queue = %+v, %v", got, err)
		}
	})
	t.Run("no key always creates a job", func(t *testing.T) {
		a, errA := s.Enqueue(t.Context(), submission(""))
		b, errB := s.Enqueue(t.Context(), submission(""))
		if errA != nil || errB != nil || a.JobID == b.JobID || a.Existing || b.Existing {
			t.Fatalf("keyless submissions: %+v %v, %+v %v", a, errA, b, errB)
		}
	})
	t.Run("keys are case-sensitive", func(t *testing.T) {
		got, err := s.Enqueue(t.Context(), submission("K"))
		if err != nil || got.Existing {
			t.Fatalf("Enqueue with key K = %+v, %v", got, err)
		}
	})
	t.Run("a finished job still owns its key", func(t *testing.T) {
		job := claimOne(t, s, jobs.DefaultQueue)
		for job.JobID != first.JobID { // other tests' jobs share the queue
			if err := s.Complete(t.Context(), job.Lease, nil); err != nil {
				t.Fatal(err)
			}
			job = claimOne(t, s, jobs.DefaultQueue)
		}
		if err := s.Complete(t.Context(), job.Lease, nil); err != nil {
			t.Fatal(err)
		}
		got, err := s.Enqueue(t.Context(), submission("k"))
		if err != nil || got != (store.Enqueued{JobID: first.JobID, Existing: true}) {
			t.Fatalf("Enqueue after the job finished = %+v, %v", got, err)
		}
	})
}

func TestEnqueueTxCommitsWithTheCallersTransaction(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	exec(t, pool, "CREATE TABLE orders (id INT PRIMARY KEY)")

	for _, commit := range []bool{false, true} {
		name := "rollback leaves no job and no order"
		if commit {
			name = "commit keeps both"
		}
		t.Run(name, func(t *testing.T) {
			tx := begin(t, pool)
			if _, err := tx.Exec(t.Context(), "INSERT INTO orders VALUES (1)"); err != nil {
				t.Fatal(err)
			}
			got, err := s.EnqueueTx(t.Context(), tx, submission("order-1"))
			if err != nil || got.Existing {
				t.Fatalf("EnqueueTx = %+v, %v", got, err)
			}
			// Another connection cannot see the job before the commit.
			if n := countJobs(t, pool); n != 0 {
				t.Fatalf("uncommitted job visible to another connection: %d jobs", n)
			}
			if commit {
				err = tx.Commit(t.Context())
			} else {
				err = tx.Rollback(t.Context())
			}
			if err != nil {
				t.Fatal(err)
			}
			var orders int
			if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM orders").Scan(&orders); err != nil {
				t.Fatal(err)
			}
			want := 0
			if commit {
				want = 1
			}
			if jobsCount := countJobs(t, pool); jobsCount != want || orders != want {
				t.Fatalf("after commit=%v: jobs=%d orders=%d, want %d each", commit, jobsCount, orders, want)
			}
		})
	}
}

func TestEnqueueTxConflictKeepsTheCallersTransactionUsable(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	if _, err := s.Enqueue(t.Context(), submission("k")); err != nil {
		t.Fatal(err)
	}
	tx := begin(t, pool)
	different := submission("k")
	different.Priority = 9
	if _, err := s.EnqueueTx(t.Context(), tx, different); !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("EnqueueTx error = %v, want ErrIdempotencyConflict", err)
	}
	// ON CONFLICT DO NOTHING raised no SQL error, so the transaction can continue.
	replay, err := s.EnqueueTx(t.Context(), tx, submission("k"))
	if err != nil || !replay.Existing {
		t.Fatalf("EnqueueTx replay in the same transaction = %+v, %v", replay, err)
	}
	fresh, err := s.EnqueueTx(t.Context(), tx, submission("k2"))
	if err != nil || fresh.Existing {
		t.Fatalf("EnqueueTx new key = %+v, %v", fresh, err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := countJobs(t, pool); n != 2 {
		t.Fatalf("jobs after commit = %d, want 2", n)
	}
}
