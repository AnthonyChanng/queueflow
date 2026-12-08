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

// ErrNotFound means no job has the requested ID.
var ErrNotFound = errors.New("job not found")

// JobView is a job's public state. It leaves out the payload, the lease token
// (which authorizes finalization), and the request fingerprint.
type JobView struct {
	ID          string
	Queue       string
	Kind        string
	Status      jobs.Status
	Priority    int
	Attempts    int
	MaxAttempts int
	NextRunAt   time.Time
	CreatedAt   time.Time
	UpdatedAt   time.Time
	FinishedAt  *time.Time
	Result      json.RawMessage // set only for succeeded jobs that returned a result
	LastError   *string
	// RetryOf is the job this one was copied from by Retry. RetriedAs is the copy
	// made of this job. Both are nil for a job never involved in a retry.
	RetryOf   *string
	RetriedAs *string
}

// AttemptView is one execution attempt, without its lease token.
type AttemptView struct {
	Number       int
	Status       string
	WorkerID     string
	ErrorClass   *string
	ErrorCode    *string
	ErrorSummary *string
	StartedAt    time.Time
	FinishedAt   *time.Time
}

// GetJob returns the job with id, or ErrNotFound.
func (s *Store) GetJob(ctx context.Context, id string) (JobView, error) {
	if !isUUID(id) {
		return JobView{}, ErrNotFound
	}
	var v JobView
	var result *string
	err := s.pool.QueryRow(ctx, `
		SELECT j.id::text, j.queue, j.kind, j.status, j.priority, j.attempts, j.max_attempts, j.next_run_at,
			j.created_at, j.updated_at, j.finished_at, j.result::text, j.last_error, j.retry_of::text,
			(SELECT r.id::text FROM jobs r WHERE r.retry_of = j.id)
		FROM jobs j WHERE j.id = $1`, id).Scan(&v.ID, &v.Queue, &v.Kind, &v.Status, &v.Priority, &v.Attempts,
		&v.MaxAttempts, &v.NextRunAt, &v.CreatedAt, &v.UpdatedAt, &v.FinishedAt, &result, &v.LastError,
		&v.RetryOf, &v.RetriedAs)
	if errors.Is(err, pgx.ErrNoRows) {
		return JobView{}, ErrNotFound
	}
	if err != nil {
		return JobView{}, fmt.Errorf("get job %s: %w", id, err)
	}
	if result != nil {
		v.Result = json.RawMessage(*result)
	}
	return v, nil
}

// ListAttempts returns a job's attempts in order, or ErrNotFound if the job does
// not exist. One statement reads both, so the answer comes from one snapshot.
func (s *Store) ListAttempts(ctx context.Context, jobID string) ([]AttemptView, error) {
	if !isUUID(jobID) {
		return nil, ErrNotFound
	}
	rows, err := s.pool.Query(ctx, `
		SELECT a.attempt_number, a.status, a.worker_id, a.error_class, a.error_code, a.error_summary,
			a.started_at, a.finished_at
		FROM jobs j LEFT JOIN job_attempts a ON a.job_id = j.id
		WHERE j.id = $1
		ORDER BY a.attempt_number`, jobID)
	if err != nil {
		return nil, fmt.Errorf("list attempts of job %s: %w", jobID, err)
	}
	found := false
	attempts := []AttemptView{}
	for rows.Next() {
		found = true
		var a AttemptView
		var number *int
		var status, worker *string
		var started *time.Time
		if err := rows.Scan(&number, &status, &worker, &a.ErrorClass, &a.ErrorCode, &a.ErrorSummary,
			&started, &a.FinishedAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("list attempts of job %s: %w", jobID, err)
		}
		if number == nil { // the job exists but has no attempts (the LEFT JOIN found none)
			continue
		}
		a.Number, a.Status, a.WorkerID, a.StartedAt = *number, *status, *worker, *started
		attempts = append(attempts, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list attempts of job %s: %w", jobID, err)
	}
	if !found {
		return nil, ErrNotFound
	}
	return attempts, nil
}

// isUUID reports whether s has the canonical 8-4-4-4-12 hex form. Checking first
// turns a malformed ID into a plain "not found" instead of a database error.
func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F') {
				return false
			}
		}
	}
	return true
}
