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

// MaxClaimBatch bounds one claim. A claimed payload can be 64 KiB, so a batch of
// 100 holds at most about 6.4 MiB of payloads in memory.
const MaxClaimBatch = 100

// ErrInvalidClaim identifies a claim request with an unusable limit, worker ID, or
// lease duration.
var ErrInvalidClaim = errors.New("invalid claim request")

// ClaimRequest asks for up to Limit due jobs from one queue.
type ClaimRequest struct {
	Queue    string
	Limit    int
	WorkerID string
	// Lease is how long the claim owns each job before recovery may take it back.
	// PostgreSQL's clock measures it. It is rounded down to whole milliseconds.
	Lease time.Duration
}

func (r ClaimRequest) validate() error {
	if err := jobs.ValidateQueue(r.Queue); err != nil {
		return err
	}
	if r.Limit < 1 || r.Limit > MaxClaimBatch {
		return fmt.Errorf("%w: limit must be 1 to %d (got %d)", ErrInvalidClaim, MaxClaimBatch, r.Limit)
	}
	if r.WorkerID == "" {
		return fmt.Errorf("%w: worker ID is required", ErrInvalidClaim)
	}
	if r.Lease < time.Millisecond {
		return fmt.Errorf("%w: lease must be at least 1ms (got %s)", ErrInvalidClaim, r.Lease)
	}
	return nil
}

// ClaimedJob is one job the caller now owns until its lease expires.
type ClaimedJob struct {
	Lease
	Kind           string
	Payload        json.RawMessage
	Attempt        int
	MaxAttempts    int
	LeaseExpiresAt time.Time
	// Waited is how long the job had been due when this claim took it: from its
	// next_run_at to the claim, both read from PostgreSQL's clock. For a job
	// enqueued to run at once, that is the time from enqueue to claim.
	Waited time.Duration
}

// One statement claims the batch, so the select, the update, and the attempt rows
// commit together or not at all.
//
//   - picked locks up to $2 due rows. SKIP LOCKED means concurrent claimers skip each
//     other's rows instead of waiting for them. MATERIALIZED makes the set
//     evaluate exactly once.
//   - claimed moves those rows to running, counts the attempt, and assigns a fresh
//     lease token. A running row is never claimed, even with an expired lease;
//     recovery closes that attempt first. It also measures how long each job
//     waited, in the database, so no second clock is involved.
//   - recorded inserts the matching running attempt rows. PostgreSQL runs a
//     data-modifying CTE to completion even though no other part reads it.
const claimSQL = `
WITH picked AS MATERIALIZED (
    SELECT id
    FROM jobs
    WHERE status = 'queued'
      AND queue = $1
      AND next_run_at <= clock_timestamp()
      AND attempts < max_attempts
    ORDER BY priority DESC, next_run_at, id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
), claimed AS (
    UPDATE jobs AS j
    SET status = 'running',
        attempts = j.attempts + 1,
        lease_token = gen_random_uuid(),
        lease_expires_at = clock_timestamp() + $3::bigint * interval '1 millisecond',
        updated_at = clock_timestamp()
    FROM picked
    WHERE j.id = picked.id
    RETURNING j.id, j.kind, j.payload, j.priority, j.next_run_at, j.attempts, j.max_attempts,
              j.scheduling_generation, j.lease_token, j.lease_expires_at,
              extract(epoch FROM clock_timestamp() - j.next_run_at)::float8 AS waited_seconds
), recorded AS (
    INSERT INTO job_attempts (job_id, attempt_number, scheduling_generation, lease_token, worker_id, status)
    SELECT id, attempts, scheduling_generation, lease_token, $4, 'running'
    FROM claimed
)
SELECT id::text, kind, payload::text, attempts, max_attempts, lease_token::text, lease_expires_at,
       waited_seconds
FROM claimed
ORDER BY priority DESC, next_run_at, id`

// Claim takes up to req.Limit due jobs from req.Queue, in priority order and then
// due-time order. It returns an empty slice when nothing is due. Run handlers only
// after Claim returns without error. An error after the statement was sent can hide
// a committed claim; those jobs stay running until their leases expire and recovery
// returns them.
func (s *Store) Claim(ctx context.Context, req ClaimRequest) ([]ClaimedJob, error) {
	if err := req.validate(); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, claimSQL, req.Queue, req.Limit, req.Lease.Milliseconds(), req.WorkerID)
	if err != nil {
		return nil, fmt.Errorf("claim from queue %q: %w", req.Queue, err)
	}
	// The statement runs in an implicit transaction that commits after the last row is
	// sent. CollectRows reads to the end and returns any commit error, so a nil error
	// here means the claim committed.
	claimed, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (ClaimedJob, error) {
		var job ClaimedJob
		var payload string
		var waited float64
		err := row.Scan(&job.JobID, &job.Kind, &payload, &job.Attempt, &job.MaxAttempts, &job.Token,
			&job.LeaseExpiresAt, &waited)
		job.Payload = json.RawMessage(payload)
		// A claim only takes due jobs, so this is never negative in practice.
		job.Waited = time.Duration(max(waited, 0) * float64(time.Second))
		return job, err
	})
	if err != nil {
		return nil, fmt.Errorf("claim from queue %q: %w", req.Queue, err)
	}
	return claimed, nil
}
