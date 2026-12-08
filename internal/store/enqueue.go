package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/jackc/pgx/v5"
)

// ErrIdempotencyConflict means the queue already has a job with this idempotency
// key whose request was different. Nothing was inserted.
var ErrIdempotencyConflict = errors.New("idempotency key already used for a different request")

// Enqueued reports the job a submission resolved to.
type Enqueued struct {
	JobID string
	// Existing is true when an earlier submission with the same key and the same
	// content created the job, so this call inserted nothing.
	Existing bool
}

// queryRower is satisfied by both *pgxpool.Pool and pgx.Tx.
type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ON CONFLICT DO NOTHING, not a check-then-insert query and not a caught unique
// violation. If a concurrent transaction is inserting the same key, PostgreSQL
// makes this statement wait for it, then do nothing if it committed. A caught
// 23505 error would also work in autocommit, but inside EnqueueTx it would abort
// the caller's whole transaction.
const insertJobSQL = `
INSERT INTO jobs (id, queue, kind, payload, priority, next_run_at, max_attempts,
                  idempotency_key, request_fingerprint, fingerprint_version)
VALUES (gen_random_uuid(), $1, $2, $3::json, $4, coalesce($5::timestamptz, clock_timestamp()), $6,
        $7, $8, $9)
ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
RETURNING id::text`

// insertNotifySQL also notifies listeners, in the same statement and so in the
// same transaction. PostgreSQL delivers the notification only if the insert
// commits, and only after it commits, so a woken worker can see the job. A
// conflict inserts no row, so it sends nothing.
const insertNotifySQL = `
WITH inserted AS (` + insertJobSQL + `
)
SELECT id, pg_notify('` + NotifyChannel + `', $1) FROM inserted`

const findKeySQL = `
SELECT id::text, request_fingerprint, fingerprint_version
FROM jobs
WHERE queue = $1 AND idempotency_key = $2`

// Enqueue durably adds a job and returns its ID once the insert has committed.
// With an idempotency key, retrying the same submission returns the first job,
// and reusing the key for different content returns ErrIdempotencyConflict.
func (s *Store) Enqueue(ctx context.Context, sub jobs.Submission) (Enqueued, error) {
	n, err := sub.Normalize()
	if err != nil {
		return Enqueued{}, err
	}
	// Each statement commits on its own. The lookup after a conflict runs in a new
	// statement, so under READ COMMITTED it sees the row that caused the conflict.
	return s.enqueue(ctx, s.pool, n)
}

// EnqueueTx adds a job inside the caller's transaction, so the job commits or rolls
// back with the caller's other changes. A job a caller inserted earlier in the same
// transaction counts for idempotency. Under REPEATABLE READ or SERIALIZABLE,
// PostgreSQL may report a serialization failure (40001) when another transaction
// committed the same key. The caller then retries its whole transaction.
func (s *Store) EnqueueTx(ctx context.Context, tx pgx.Tx, sub jobs.Submission) (Enqueued, error) {
	n, err := sub.Normalize()
	if err != nil {
		return Enqueued{}, err
	}
	return s.enqueue(ctx, tx, n)
}

func (s *Store) enqueue(ctx context.Context, db queryRower, n jobs.Normalized) (Enqueued, error) {
	sql, dest := insertJobSQL, []any{new(string)}
	if s.notify {
		// pg_notify returns void; a nil destination skips that column.
		sql, dest = insertNotifySQL, append(dest, nil)
	}
	err := db.QueryRow(ctx, sql, n.Queue, n.Kind, string(n.Payload), n.Priority, n.RunAt,
		n.MaxAttempts, n.IdempotencyKey, n.Fingerprint[:], jobs.FingerprintVersion).Scan(dest...)
	id := *dest[0].(*string)
	if err == nil {
		return Enqueued{JobID: id}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) || n.IdempotencyKey == nil {
		return Enqueued{}, fmt.Errorf("insert job: %w", err)
	}

	// The key exists in this queue. Same content means this is a retry.
	var stored []byte
	var version int
	err = db.QueryRow(ctx, findKeySQL, n.Queue, *n.IdempotencyKey).Scan(&id, &stored, &version)
	if err != nil {
		// No row is possible only if the conflicting row is invisible to this snapshot.
		return Enqueued{}, fmt.Errorf("look up job with the conflicting idempotency key: %w", err)
	}
	if version != jobs.FingerprintVersion || !bytes.Equal(stored, n.Fingerprint[:]) {
		return Enqueued{}, fmt.Errorf("%w: job %s", ErrIdempotencyConflict, id)
	}
	return Enqueued{JobID: id, Existing: true}, nil
}
