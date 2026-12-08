package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// NotifyChannel is the PostgreSQL channel that new jobs are announced on. The
// payload is the job's queue. Channels are per database, not per schema, so
// separate schemas in one database wake each other's workers. That costs an
// empty claim, never a wrong one.
const NotifyChannel = "queueflow_jobs"

// MaxRecoverBatch bounds one RecoverExpired call.
const MaxRecoverBatch = 1000

// Error codes recorded on attempts that their worker did not finish.
const (
	CodeLeaseExpired   = "lease_expired"
	CodeWorkerShutdown = "worker_shutdown"
)

// The heartbeat locks the row before checking expiry, as finalization does, so
// an expired lease is never extended. Recovery may already be waiting to take
// that job back.
const heartbeatSQL = `
UPDATE jobs
SET lease_expires_at = clock_timestamp() + $3::bigint * interval '1 millisecond',
    updated_at = clock_timestamp()
WHERE ` + leaseHeld + `
RETURNING lease_expires_at`

// Heartbeat extends the lease to now plus d, measured by PostgreSQL's clock, and
// returns the new expiry. It returns ErrLeaseLost, changing nothing, if the lease
// is no longer current and unexpired. The worker must then stop the handler.
func (s *Store) Heartbeat(ctx context.Context, lease Lease, d time.Duration) (time.Time, error) {
	if d < time.Millisecond {
		return time.Time{}, fmt.Errorf("%w: lease must be at least 1ms (got %s)", ErrInvalidClaim, d)
	}
	var expires time.Time
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if _, _, err := lockJob(ctx, tx, lease); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, heartbeatSQL, lease.JobID, lease.Token, d.Milliseconds()).Scan(&expires)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrLeaseLost
		}
		return err
	})
	if err != nil {
		return time.Time{}, fmt.Errorf("heartbeat job %s: %w", lease.JobID, err)
	}
	return expires, nil
}

// Release gives a job back because its worker is stopping before the attempt
// finished. The attempt is recorded as a retryable failure with code
// worker_shutdown, and the job is due again at once, without backoff. The attempt
// still counts: a job released on its last allowed attempt becomes dead.
func (s *Store) Release(ctx context.Context, lease Lease, summary string) (jobs.Status, error) {
	failure := Failure{Class: jobs.ErrorRetryable, Code: CodeWorkerShutdown, Summary: summary}
	status, err := s.fail(ctx, lease, failure, func(int) time.Duration { return 0 })
	if err != nil {
		return "", fmt.Errorf("release job %s: %w", lease.JobID, err)
	}
	return status, nil
}

// One statement recovers a batch.
//
//   - expired locks running jobs whose lease has passed. SKIP LOCKED skips a job
//     whose worker is heartbeating or finalizing it right now, and lets several
//     recovery loops run at once without waiting for or repeating each other's
//     work. Under READ COMMITTED, a lease extended by a heartbeat that committed
//     after this statement began is checked again and no longer matches.
//   - closed finishes the attempt that held the lease. It locks attempt rows after
//     job rows, the same order finalization uses.
//   - recovered moves each job whose attempt closed back to queued, due now, or
//     to dead if it has no attempts left. A crashed worker is detected only after
//     its lease expires, so a job that crashes its worker each time is retried at
//     most once per lease duration.
const recoverSQL = `
WITH expired AS MATERIALIZED (
    SELECT id, lease_token, attempts
    FROM jobs
    WHERE status = 'running' AND lease_expires_at <= clock_timestamp()
    ORDER BY lease_expires_at, id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
), closed AS (
    UPDATE job_attempts AS a
    SET status = 'lease_expired', error_class = 'retryable', error_code = '` + CodeLeaseExpired + `',
        error_summary = 'the worker stopped renewing its lease before the attempt finished',
        finished_at = clock_timestamp()
    FROM expired AS e
    WHERE a.job_id = e.id AND a.lease_token = e.lease_token
      AND a.attempt_number = e.attempts AND a.status = 'running'
    RETURNING a.job_id
), recovered AS (
    UPDATE jobs AS j
    SET status = CASE WHEN j.attempts >= j.max_attempts THEN 'dead' ELSE 'queued' END,
        last_error = 'lease expired: the worker stopped renewing it before the attempt finished',
        lease_token = NULL,
        lease_expires_at = NULL,
        next_run_at = CASE WHEN j.attempts >= j.max_attempts THEN j.next_run_at ELSE clock_timestamp() END,
        scheduling_generation = CASE WHEN j.attempts >= j.max_attempts
            THEN j.scheduling_generation ELSE j.scheduling_generation + 1 END,
        finished_at = CASE WHEN j.attempts >= j.max_attempts THEN clock_timestamp() END,
        updated_at = clock_timestamp()
    FROM closed AS c
    WHERE j.id = c.job_id
    RETURNING j.status
)
SELECT (SELECT count(*) FROM expired),
       count(*) FILTER (WHERE status = 'queued'),
       count(*) FILTER (WHERE status = 'dead')
FROM recovered`

// Recovery counts what one RecoverExpired call did.
type Recovery struct {
	Requeued int // jobs due again at once
	Killed   int // jobs that had used their last attempt
}

// Total is the number of jobs recovered.
func (r Recovery) Total() int { return r.Requeued + r.Killed }

// RecoverExpired takes back up to limit running jobs whose lease has expired. It
// is safe to run from every worker at once.
func (s *Store) RecoverExpired(ctx context.Context, limit int) (Recovery, error) {
	if limit < 1 || limit > MaxRecoverBatch {
		return Recovery{}, fmt.Errorf("%w: recovery limit must be 1 to %d (got %d)", ErrInvalidClaim, MaxRecoverBatch, limit)
	}
	var r Recovery
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		var expired int
		if err := tx.QueryRow(ctx, recoverSQL, limit).Scan(&expired, &r.Requeued, &r.Killed); err != nil {
			return err
		}
		// The claim writes the running attempt with the lease token, so every expired
		// job has one. If not, the data is corrupt; roll back and report it.
		if expired != r.Total() {
			return fmt.Errorf("%d expired leases but %d running attempts to close", expired, r.Total())
		}
		return nil
	})
	if err != nil {
		return Recovery{}, fmt.Errorf("recover expired leases: %w", err)
	}
	return r, nil
}

// Listener receives new-job notifications on a dedicated connection.
type Listener struct {
	conn *pgxpool.Conn
}

// Listen takes a connection from the pool and subscribes it to NotifyChannel.
// A notification for a job that commits after Listen returns is never missed
// while the connection is up. Close the Listener to return the connection's slot.
func (s *Store) Listen(ctx context.Context) (*Listener, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("listen: acquire connection: %w", err)
	}
	l := &Listener{conn: conn}
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{NotifyChannel}.Sanitize()); err != nil {
		l.Close()
		return nil, fmt.Errorf("listen on %s: %w", NotifyChannel, err)
	}
	return l, nil
}

// Wait blocks until a notification arrives and returns its queue. An error other
// than ctx's means the connection failed: Close this Listener and open another,
// then poll once, because notifications sent in between are lost.
func (l *Listener) Wait(ctx context.Context) (queue string, err error) {
	n, err := l.conn.Conn().WaitForNotification(ctx)
	if err != nil {
		return "", err
	}
	return n.Payload, nil
}

// Close closes the connection rather than returning it to the pool, so no other
// caller receives a connection that is still subscribed.
func (l *Listener) Close() {
	conn := l.conn.Hijack()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = conn.Close(ctx)
}
