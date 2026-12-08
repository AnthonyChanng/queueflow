package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/jackc/pgx/v5"
)

// Errors from the operator actions below.
var (
	// ErrNotCancellable means the job is not queued. A running job cannot be
	// cancelled in this release, and a finished one has nothing left to cancel.
	ErrNotCancellable = errors.New("job cannot be cancelled")
	// ErrNotRetryable means the job has not ended as dead or cancelled.
	ErrNotRetryable = errors.New("job cannot be retried")
)

// QueueStats counts one queue's jobs by state.
type QueueStats struct {
	Queue  string
	Queued int64 // waiting to run, including jobs scheduled for later
	Due    int64 // the part of Queued that is due now: the backlog workers have not reached
	// Running, Succeeded, Dead, and Cancelled count jobs in those states.
	Running, Succeeded, Dead, Cancelled int64
	// OldestDue is how long the longest-waiting due job has been due. It is nil
	// when no job is due.
	OldestDue *time.Duration
}

// One instant, statement_timestamp(), decides what is due, so Due and OldestDue
// describe the same moment.
const statsSQL = `
SELECT queue,
       count(*) FILTER (WHERE status = 'queued'),
       count(*) FILTER (WHERE status = 'queued' AND next_run_at <= statement_timestamp()),
       count(*) FILTER (WHERE status = 'running'),
       count(*) FILTER (WHERE status = 'succeeded'),
       count(*) FILTER (WHERE status = 'dead'),
       count(*) FILTER (WHERE status = 'cancelled'),
       extract(epoch FROM statement_timestamp()
           - min(next_run_at) FILTER (WHERE status = 'queued' AND next_run_at <= statement_timestamp()))::float8
FROM jobs
GROUP BY queue
ORDER BY queue`

// Stats returns job counts for every queue that has a job, in queue order. It
// reads the whole jobs table, so its cost grows with the table: finished jobs
// stay there until something deletes them.
func (s *Store) Stats(ctx context.Context) ([]QueueStats, error) {
	rows, err := s.pool.Query(ctx, statsSQL)
	if err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}
	stats, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (QueueStats, error) {
		var q QueueStats
		var oldest *float64
		err := row.Scan(&q.Queue, &q.Queued, &q.Due, &q.Running, &q.Succeeded, &q.Dead, &q.Cancelled, &oldest)
		if oldest != nil {
			d := time.Duration(max(*oldest, 0) * float64(time.Second))
			q.OldestDue = &d
		}
		return q, err
	})
	if err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}
	return stats, nil
}

// target locks the job before reading its status. If a claim holds the row, this
// waits for it and then reads the claimed row, so the status returned is the one
// the UPDATE acted on. A claim that comes second skips the locked row and, once
// this commits, no longer finds it queued.
const cancelSQL = `
WITH target AS MATERIALIZED (
    SELECT id, status FROM jobs WHERE id = $1 FOR UPDATE
), cancelled AS (
    UPDATE jobs AS j
    SET status = 'cancelled', finished_at = clock_timestamp(), updated_at = clock_timestamp()
    FROM target AS t
    WHERE j.id = t.id AND t.status = 'queued'
    RETURNING j.id
)
SELECT t.status, EXISTS (SELECT 1 FROM cancelled)
FROM target AS t`

// Cancel moves a queued job to cancelled, which is final: no worker will run it.
// That includes a job waiting to retry after a failed attempt. It returns
// ErrNotFound for an unknown ID and ErrNotCancellable, naming the job's status,
// for a job that is running or already finished.
func (s *Store) Cancel(ctx context.Context, id string) error {
	if !isUUID(id) {
		return ErrNotFound
	}
	var status jobs.Status
	var cancelled bool
	err := s.pool.QueryRow(ctx, cancelSQL, id).Scan(&status, &cancelled)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("cancel job %s: %w", id, err)
	}
	if !cancelled {
		return fmt.Errorf("%w: job %s is %s, not queued", ErrNotCancellable, id, status)
	}
	return nil
}

// A dead or cancelled job never changes again, so source needs no lock. The copy
// gets a new ID, zero attempts, and no idempotency key: the source keeps its key,
// so a client that resubmits with it still gets the source job.
//
// ON CONFLICT covers two operators retrying the same job at once: the second
// insert waits for the first, then does nothing.
const retrySQL = `
WITH source AS (
    SELECT id, queue, kind, payload, priority, max_attempts, request_fingerprint,
           fingerprint_version, status
    FROM jobs
    WHERE id = $1
), inserted AS (
    INSERT INTO jobs (id, queue, kind, payload, priority, max_attempts,
                      request_fingerprint, fingerprint_version, retry_of)
    SELECT gen_random_uuid(), queue, kind, payload, priority, max_attempts,
           request_fingerprint, fingerprint_version, id
    FROM source
    WHERE status IN ('dead', 'cancelled')
    ON CONFLICT (retry_of) WHERE retry_of IS NOT NULL DO NOTHING
    RETURNING id
)
SELECT s.status, s.queue, (SELECT id::text FROM inserted)
FROM source AS s`

// Retry runs a dead or cancelled job again by enqueuing a copy of it: the same
// queue, kind, payload, priority, and attempt limit, due now. The finished job is
// not changed, so its attempts stay on record, and the two are linked (see
// JobView). A job has at most one retry: a second call returns the same copy with
// Existing set. To run the work a third time, retry the copy.
//
// It returns ErrNotFound for an unknown ID and ErrNotRetryable, naming the job's
// status, for a job that is queued, running, or succeeded.
func (s *Store) Retry(ctx context.Context, id string) (Enqueued, error) {
	if !isUUID(id) {
		return Enqueued{}, ErrNotFound
	}
	var out Enqueued
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		var status jobs.Status
		var queue string
		var copyID *string
		err := tx.QueryRow(ctx, retrySQL, id).Scan(&status, &queue, &copyID)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if status != jobs.StatusDead && status != jobs.StatusCancelled {
			return fmt.Errorf("%w: job %s is %s, not dead or cancelled", ErrNotRetryable, id, status)
		}
		if copyID == nil {
			// The retry already exists. A new statement sees the row that caused
			// the conflict.
			out.Existing = true
			return tx.QueryRow(ctx, `SELECT id::text FROM jobs WHERE retry_of = $1`, id).Scan(&out.JobID)
		}
		out.JobID = *copyID
		if s.notify {
			// Sent when this transaction commits, so a woken worker can see the job.
			_, err = tx.Exec(ctx, `SELECT pg_notify($1, $2)`, NotifyChannel, queue)
		}
		return err
	})
	switch {
	case errors.Is(err, ErrNotFound), errors.Is(err, ErrNotRetryable):
		return Enqueued{}, err // already says which job and why
	case err != nil:
		return Enqueued{}, fmt.Errorf("retry job %s: %w", id, err)
	}
	return out, nil
}
