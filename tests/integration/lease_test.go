//go:build integration

package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

// expireLease moves a running job's lease into the past, as if its worker had
// stopped renewing it.
func expireLease(t *testing.T, pool *pgxpool.Pool, id string) {
	t.Helper()
	exec(t, pool, `UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second'
		WHERE id = $1 AND status = 'running'`, id)
}

func TestHeartbeatExtendsOnlyACurrentLease(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	id := enqueue(t, pool, jobSpec{})
	job := claimOne(t, s, jobs.DefaultQueue)

	expires, err := s.Heartbeat(t.Context(), job.Lease, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !expires.After(job.LeaseExpiresAt.Add(50 * time.Minute)) {
		t.Fatalf("heartbeat expiry %s, claim expiry %s: want about an hour later", expires, job.LeaseExpiresAt)
	}
	var stored time.Time
	if err := pool.QueryRow(t.Context(), `SELECT lease_expires_at FROM jobs WHERE id = $1`, id).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if !stored.Equal(expires) {
		t.Fatalf("stored expiry %s, returned %s", stored, expires)
	}

	// A wrong token, an expired lease, and a finished job are all lost leases.
	if _, err := s.Heartbeat(t.Context(), store.Lease{JobID: id, Token: leaseToken}, time.Hour); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("heartbeat with another token: %v", err)
	}
	expireLease(t, pool, id)
	before := snapshot(t, pool, id)
	if _, err := s.Heartbeat(t.Context(), job.Lease, time.Hour); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("heartbeat on an expired lease: %v", err)
	}
	if after := snapshot(t, pool, id); after != before {
		t.Fatalf("a rejected heartbeat changed the job:\nbefore %s\nafter  %s", before, after)
	}
	if _, err := s.Heartbeat(t.Context(), job.Lease, 0); !errors.Is(err, store.ErrInvalidClaim) {
		t.Fatalf("zero heartbeat duration: %v", err)
	}
}

func TestReleaseRequeuesAtOnceAndCountsTheAttempt(t *testing.T) {
	pool := newDatabase(t, true)
	// A real backoff: Release must ignore it.
	s := newStore(t, pool, jobs.Backoff{Base: time.Hour, Cap: time.Hour, Random: func() float64 { return 0.99 }})
	id := enqueue(t, pool, jobSpec{maxAttempts: 2})

	first := claimOne(t, s, jobs.DefaultQueue)
	if status, err := s.Release(t.Context(), first.Lease, "stopped by worker shutdown: context canceled"); err != nil || status != jobs.StatusQueued {
		t.Fatalf("Release = %s, %v; want queued", status, err)
	}
	if row := loadJob(t, pool, id); row.status != "queued" || !row.due || row.hasLease || row.generation != 2 ||
		row.lastError != "stopped by worker shutdown: context canceled" {
		t.Fatalf("released job = %+v", row)
	}
	if _, err := s.Release(t.Context(), first.Lease, "again"); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("second release of the same lease: %v", err)
	}

	second := claimOne(t, s, jobs.DefaultQueue)
	if status, err := s.Release(t.Context(), second.Lease, "stopped"); err != nil || status != jobs.StatusDead {
		t.Fatalf("Release on the last attempt = %s, %v; want dead", status, err)
	}
	attempts := loadAttempts(t, pool, id)
	for _, a := range attempts {
		if a.status != "failed" || a.class != "retryable" || a.code != store.CodeWorkerShutdown || !a.finished {
			t.Fatalf("attempt = %+v", a)
		}
	}
	if len(attempts) != 2 {
		t.Fatalf("%d attempts, want 2", len(attempts))
	}
}

func TestRecoverExpiredRequeuesThenKills(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	id := enqueue(t, pool, jobSpec{maxAttempts: 2})
	healthy := enqueue(t, pool, jobSpec{queue: "other"})
	waiting := enqueue(t, pool, jobSpec{queue: "idle"})
	first := claimOne(t, s, jobs.DefaultQueue)
	claimOne(t, s, "other")

	// Nothing has expired yet.
	if r, err := s.RecoverExpired(t.Context(), 10); err != nil || r.Total() != 0 {
		t.Fatalf("recovery before expiry = %+v, %v", r, err)
	}
	expireLease(t, pool, id)
	r, err := s.RecoverExpired(t.Context(), 10)
	if err != nil || r != (store.Recovery{Requeued: 1}) {
		t.Fatalf("recovery = %+v, %v; want one requeued", r, err)
	}
	row := loadJob(t, pool, id)
	if row.status != "queued" || !row.due || row.hasLease || row.generation != 2 || row.attempts != 1 || row.finished {
		t.Fatalf("recovered job = %+v", row)
	}
	attempts := loadAttempts(t, pool, id)
	if len(attempts) != 1 || attempts[0].status != "lease_expired" || attempts[0].class != "retryable" ||
		attempts[0].code != store.CodeLeaseExpired || !attempts[0].finished {
		t.Fatalf("attempts = %+v", attempts)
	}
	// The old lease can no longer finish the job.
	if err := s.Complete(t.Context(), first.Lease, json.RawMessage(`{}`)); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("complete with the recovered lease: %v", err)
	}

	claimOne(t, s, jobs.DefaultQueue)
	expireLease(t, pool, id)
	if r, err := s.RecoverExpired(t.Context(), 10); err != nil || r != (store.Recovery{Killed: 1}) {
		t.Fatalf("recovery on the last attempt = %+v, %v; want one dead", r, err)
	}
	if row := loadJob(t, pool, id); row.status != "dead" || !row.finished || row.hasLease || row.generation != 2 {
		t.Fatalf("job after its last lease expired = %+v", row)
	}
	if got := loadJob(t, pool, healthy).status; got != "running" {
		t.Fatalf("job with a current lease = %s, want running", got)
	}
	if got := loadJob(t, pool, waiting).status; got != "queued" {
		t.Fatalf("queued job = %s, want queued", got)
	}
}

func TestRecoverExpiredHonorsBatchAndSkipsLockedJobs(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	for range 3 {
		enqueue(t, pool, jobSpec{})
	}
	claimed := claim(t, s, jobs.DefaultQueue, 3)
	exec(t, pool, `UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second'`)

	// A worker finalizing or heartbeating holds the job's row lock. Recovery skips
	// that job instead of waiting for it.
	tx := begin(t, pool)
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE`, claimed[0].JobID); err != nil {
		t.Fatal(err)
	}
	if r, err := s.RecoverExpired(t.Context(), 1); err != nil || r.Total() != 1 {
		t.Fatalf("batch of 1 = %+v, %v", r, err)
	}
	if r, err := s.RecoverExpired(t.Context(), 10); err != nil || r.Total() != 1 {
		t.Fatalf("recovery with one job locked = %+v, %v; want the one unlocked job", r, err)
	}
	if got := loadJob(t, pool, claimed[0].JobID).status; got != "running" {
		t.Fatalf("locked job = %s, want running", got)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if r, err := s.RecoverExpired(t.Context(), 10); err != nil || r.Total() != 1 {
		t.Fatalf("recovery after the lock was released = %+v, %v", r, err)
	}
	if _, err := s.RecoverExpired(t.Context(), 0); !errors.Is(err, store.ErrInvalidClaim) {
		t.Fatalf("zero limit: %v", err)
	}
}

func TestEnqueueNotifiesOnlyForCommittedNewJobs(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry, store.WithNotify())
	listener, err := s.Listen(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	// Notifications are per database, so name this test's queues uniquely.
	suffix := rand.Text()[:10]
	queue := func(name string) string { return name + "-" + suffix }
	next := func() string {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		for {
			q, err := listener.Wait(ctx)
			if err != nil {
				t.Fatalf("wait for a notification: %v", err)
			}
			if len(q) > len(suffix) && q[len(q)-len(suffix):] == suffix {
				return q
			}
		}
	}
	sub := func(q, key string) jobs.Submission {
		return jobs.Submission{Queue: q, Kind: "numbers.aggregate", Payload: json.RawMessage(`{"numbers":[1]}`), IdempotencyKey: key}
	}

	if _, err := s.Enqueue(t.Context(), sub(queue("first"), "k")); err != nil {
		t.Fatal(err)
	}
	if got := next(); got != queue("first") {
		t.Fatalf("notification = %q, want %q", got, queue("first"))
	}

	// Neither a replay nor a rolled-back insert notifies. Notifications arrive in
	// commit order, so if either did, it would arrive before the last one.
	if e, err := s.Enqueue(t.Context(), sub(queue("first"), "k")); err != nil || !e.Existing {
		t.Fatalf("replay = %+v, %v", e, err)
	}
	tx := begin(t, pool)
	if _, err := s.EnqueueTx(t.Context(), tx, sub(queue("rolled-back"), "")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	tx = begin(t, pool)
	if _, err := s.EnqueueTx(t.Context(), tx, sub(queue("committed"), "")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := next(); got != queue("committed") {
		t.Fatalf("notification = %q, want %q", got, queue("committed"))
	}
}
