package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/jackc/pgx/v5"
)

// MaxResultBytes matches the database limit on a job's result JSON.
const MaxResultBytes = 64 << 10

// ErrInvalidResult identifies a result that is not JSON or is over MaxResultBytes.
var ErrInvalidResult = errors.New("invalid job result")

// Failure describes why an attempt failed. Code and Summary are cleaned and cut to
// jobs.MaxErrorCodeBytes and jobs.MaxErrorSummaryBytes before they are stored.
type Failure struct {
	Class   jobs.ErrorClass
	Code    string // optional short machine-readable cause, such as "timeout"
	Summary string // human-readable message; keep secrets and payloads out of it
}

// Every finalization locks the job row before its attempt row. A fixed order means
// a finalizer and the recovery process cannot deadlock.
//
// lockJob checks status and token when the lock is taken. Expiry is checked by the
// job UPDATE that follows, while this transaction holds the lock. PostgreSQL
// evaluates a locking statement's WHERE clause before it waits for a lock. It
// evaluates it again afterwards only if the blocking transaction changed the row.
// Checking expiry in a later statement measures it after the lock is granted.
const lockJobSQL = `
SELECT attempts, max_attempts
FROM jobs
WHERE id = $1 AND status = 'running' AND lease_token = $2
FOR UPDATE`

const leaseHeld = `id = $1 AND status = 'running' AND lease_token = $2 AND lease_expires_at > clock_timestamp()`

const completeJobSQL = `
UPDATE jobs
SET status = 'succeeded', result = $3::json, lease_token = NULL, lease_expires_at = NULL,
    finished_at = clock_timestamp(), updated_at = clock_timestamp()
WHERE ` + leaseHeld

const retryJobSQL = `
UPDATE jobs
SET status = 'queued', last_error = $3, lease_token = NULL, lease_expires_at = NULL,
    next_run_at = clock_timestamp() + $4::bigint * interval '1 microsecond',
    scheduling_generation = scheduling_generation + 1, updated_at = clock_timestamp()
WHERE ` + leaseHeld

const killJobSQL = `
UPDATE jobs
SET status = 'dead', last_error = $3, lease_token = NULL, lease_expires_at = NULL,
    finished_at = clock_timestamp(), updated_at = clock_timestamp()
WHERE ` + leaseHeld

const finishAttemptSQL = `
UPDATE job_attempts
SET status = $4, error_class = $5, error_code = NULLIF($6, ''), error_summary = NULLIF($7, ''),
    finished_at = clock_timestamp()
WHERE job_id = $1 AND lease_token = $2 AND attempt_number = $3 AND status = 'running'`

// Complete records success for the attempt that lease identifies. A nil result
// stores SQL NULL. It returns ErrLeaseLost, changing nothing, if the lease is no
// longer current and unexpired.
func (s *Store) Complete(ctx context.Context, lease Lease, result json.RawMessage) error {
	var resultText *string
	if result != nil {
		if len(result) > MaxResultBytes {
			return fmt.Errorf("%w: %d bytes exceeds %d", ErrInvalidResult, len(result), MaxResultBytes)
		}
		if !json.Valid(result) {
			return fmt.Errorf("%w: not valid JSON", ErrInvalidResult)
		}
		text := string(result)
		resultText = &text
	}
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		attempt, _, err := lockJob(ctx, tx, lease)
		if err != nil {
			return err
		}
		if err := updateJob(ctx, tx, completeJobSQL, lease, resultText); err != nil {
			return err
		}
		return finishAttempt(ctx, tx, lease, attempt, "succeeded", Failure{})
	})
	if err != nil {
		return fmt.Errorf("complete job %s: %w", lease.JobID, err)
	}
	return nil
}

// Fail records a failed attempt. A retryable failure with attempts remaining sends
// the job back to queued, due after a backoff delay. A permanent failure, or the
// last allowed attempt, makes it dead. Fail returns the job's new status, or
// ErrLeaseLost, changing nothing, if the lease is no longer current and unexpired.
func (s *Store) Fail(ctx context.Context, lease Lease, failure Failure) (jobs.Status, error) {
	status, err := s.fail(ctx, lease, failure, s.backoff.Delay)
	if err != nil {
		return "", fmt.Errorf("fail job %s: %w", lease.JobID, err)
	}
	return status, nil
}

// fail records a failed attempt and requeues the job after delay(attempts), or
// makes it dead.
func (s *Store) fail(ctx context.Context, lease Lease, failure Failure, delay func(attempts int) time.Duration) (jobs.Status, error) {
	if err := failure.Class.Validate(); err != nil {
		return "", err
	}
	failure.Code = jobs.CleanErrorText(failure.Code, jobs.MaxErrorCodeBytes)
	failure.Summary = jobs.CleanErrorText(failure.Summary, jobs.MaxErrorSummaryBytes)
	var lastError *string
	if failure.Summary != "" {
		lastError = &failure.Summary
	}

	var next jobs.Status
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		attempt, maxAttempts, err := lockJob(ctx, tx, lease)
		if err != nil {
			return err
		}
		if failure.Class == jobs.ErrorPermanent || attempt >= maxAttempts {
			next = jobs.StatusDead
			err = updateJob(ctx, tx, killJobSQL, lease, lastError)
		} else {
			next = jobs.StatusQueued
			// PostgreSQL timestamps have microsecond resolution.
			err = updateJob(ctx, tx, retryJobSQL, lease, lastError, delay(attempt).Microseconds())
		}
		if err != nil {
			return err
		}
		return finishAttempt(ctx, tx, lease, attempt, "failed", failure)
	})
	if err != nil {
		return "", err
	}
	return next, nil
}

func lockJob(ctx context.Context, tx pgx.Tx, lease Lease) (attempt, maxAttempts int, err error) {
	err = tx.QueryRow(ctx, lockJobSQL, lease.JobID, lease.Token).Scan(&attempt, &maxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, ErrLeaseLost
	}
	if err != nil {
		return 0, 0, fmt.Errorf("lock job: %w", err)
	}
	return attempt, maxAttempts, nil
}

// updateJob runs one of the job UPDATEs above. No affected row means the lease
// expired before the lock was granted.
func updateJob(ctx context.Context, tx pgx.Tx, sql string, lease Lease, args ...any) error {
	tag, err := tx.Exec(ctx, sql, append([]any{lease.JobID, lease.Token}, args...)...)
	if err != nil {
		return fmt.Errorf("update job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

func finishAttempt(ctx context.Context, tx pgx.Tx, lease Lease, attempt int, status string, failure Failure) error {
	var class *string
	if failure.Class != "" {
		c := string(failure.Class)
		class = &c
	}
	tag, err := tx.Exec(ctx, finishAttemptSQL, lease.JobID, lease.Token, attempt, status, class, failure.Code, failure.Summary)
	if err != nil {
		return fmt.Errorf("update attempt %d: %w", attempt, err)
	}
	// The claim wrote this row in the same transaction that set the token. If it is
	// missing, the data is corrupt, so roll back rather than finish the job alone.
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("attempt %d of job %s with the current lease: %d rows updated, want 1",
			attempt, lease.JobID, tag.RowsAffected())
	}
	return nil
}
