//go:build integration

package integration_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestJobConstraints(t *testing.T) {
	pool := newDatabase(t, true)
	tests := []struct {
		name string
		set  string
		code string
	}{
		{"unknown status", "status = 'retry'", "23514"},
		{"missing status", "status = NULL", "23502"},
		{"zero attempt limit", "max_attempts = 0", "23514"},
		{"excessive attempt limit", "max_attempts = 11", "23514"},
		{"negative attempts", "attempts = -1", "23514"},
		{"exhausted budget exceeded", "attempts = 4", "23514"},
		{"running without lease", "status = 'running', attempts = 1", "23514"},
		{"running without expiry", "status = 'running', attempts = 1, lease_token = '" + leaseToken + "'", "23514"},
		{"running without token", "status = 'running', attempts = 1, lease_expires_at = clock_timestamp()", "23514"},
		{"queued with lease", "lease_token = '" + leaseToken + "', lease_expires_at = clock_timestamp()", "23514"},
		{"running without attempt", "status = 'running', lease_token = '" + leaseToken + "', lease_expires_at = clock_timestamp()", "23514"},
		{"success without finish", "status = 'succeeded', attempts = 1", "23514"},
		{"dead without finish", "status = 'dead', attempts = 1", "23514"},
		{"queued with finish", "finished_at = clock_timestamp()", "23514"},
		{"queued with result", "result = '{}'", "23514"},
		{"zero generation", "scheduling_generation = 0", "23514"},
		{"empty key", "idempotency_key = ''", "23514"},
		{"long key in bytes", "idempotency_key = repeat('é', 65)", "23514"},
		{"short fingerprint", "request_fingerprint = decode('00', 'hex')", "23514"},
		{"missing fingerprint", "request_fingerprint = NULL", "23502"},
		{"zero fingerprint version", "fingerprint_version = 0", "23514"},
		{"large payload", "payload = to_json(repeat('x', 65535))", "23514"},
		{"large error", "last_error = repeat('x', 4097)", "23514"},
		{"large result", "status = 'succeeded', attempts = 1, finished_at = clock_timestamp(), result = to_json(repeat('x', 65535))", "23514"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx := begin(t, pool)
			insertJob(t, tx, jobID)
			// These SQL fragments are fixed test fixtures, never external input.
			_, err := tx.Exec(t.Context(), "UPDATE jobs SET "+tt.set+" WHERE id = $1", jobID)
			requirePGError(t, err, tt.code)
		})
	}
}

func TestValidJobStates(t *testing.T) {
	pool := newDatabase(t, true)
	for _, status := range []string{"queued", "running", "succeeded", "dead"} {
		t.Run(status, func(t *testing.T) {
			tx := begin(t, pool)
			insertJob(t, tx, jobID)
			_, err := tx.Exec(t.Context(), `UPDATE jobs SET status = $1, attempts = 1,
				lease_token = CASE WHEN $1 = 'running' THEN $2::uuid END,
				lease_expires_at = CASE WHEN $1 = 'running' THEN clock_timestamp() + interval '45 seconds' END,
				finished_at = CASE WHEN $1 IN ('succeeded', 'dead') THEN clock_timestamp() END
				WHERE id = $3`, status, leaseToken, jobID)
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestJobDefaultsAndAcceptedBounds(t *testing.T) {
	pool := newDatabase(t, true)
	tx := begin(t, pool)
	insertJob(t, tx, jobID)
	var status string
	var attempts, limit, generation int
	if err := tx.QueryRow(t.Context(), `SELECT status, attempts, max_attempts, scheduling_generation
		FROM jobs WHERE id = $1`, jobID).Scan(&status, &attempts, &limit, &generation); err != nil {
		t.Fatal(err)
	}
	if status != "queued" || attempts != 0 || limit != 3 || generation != 1 {
		t.Fatalf("unexpected defaults: status=%s attempts=%d limit=%d generation=%d", status, attempts, limit, generation)
	}
	for _, limit := range []int{1, 10} {
		if _, err := tx.Exec(t.Context(), "UPDATE jobs SET max_attempts = $1, attempts = $1 WHERE id = $2", limit, jobID); err != nil {
			t.Fatal(err)
		}
	}
	// Check exact byte limits and JSON numeric preservation, as well as rejection.
	payload := `{"whole":9007199254740993,"decimal":1.0}`
	if _, err := tx.Exec(t.Context(), `UPDATE jobs SET payload = $1,
		idempotency_key = repeat('é', 64), last_error = repeat('x', 4096),
		status = 'succeeded', finished_at = clock_timestamp(), result = to_json(repeat('x', 65534))
		WHERE id = $2`, payload, jobID); err != nil {
		t.Fatal(err)
	}
	var stored string
	if err := tx.QueryRow(t.Context(), "SELECT payload::text FROM jobs WHERE id = $1", jobID).Scan(&stored); err != nil || stored != payload {
		t.Fatalf("stored payload=%q error=%v", stored, err)
	}
}

func TestAttemptConstraints(t *testing.T) {
	pool := newDatabase(t, true)
	tests := []struct{ name, set, code string }{
		{"unknown status", "status = 'queued'", "23514"},
		{"zero attempt", "attempt_number = 0", "23514"},
		{"excessive attempt", "attempt_number = 11", "23514"},
		{"zero generation", "scheduling_generation = 0", "23514"},
		{"missing lease", "lease_token = NULL", "23502"},
		{"empty worker", "worker_id = ''", "23514"},
		{"running with finish", "finished_at = clock_timestamp()", "23514"},
		{"success without finish", "status = 'succeeded'", "23514"},
		{"failure without finish", "status = 'failed', error_class = 'retryable'", "23514"},
		{"failure without class", "status = 'failed', finished_at = clock_timestamp()", "23514"},
		{"unknown class", "status = 'failed', finished_at = clock_timestamp(), error_class = 'unknown'", "23514"},
		{"running with class", "error_class = 'permanent'", "23514"},
		{"large error", "error_summary = repeat('x', 4097)", "23514"},
		{"missing parent", "job_id = '" + otherJobID + "'", "23503"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx := begin(t, pool)
			insertJob(t, tx, jobID)
			insertAttempt(t, tx)
			_, err := tx.Exec(t.Context(), "UPDATE job_attempts SET "+tt.set+" WHERE job_id = $1", jobID)
			requirePGError(t, err, tt.code)
		})
	}
}

func TestValidAttemptStates(t *testing.T) {
	pool := newDatabase(t, true)
	for _, status := range []string{"running", "succeeded", "failed", "timed_out", "lease_expired"} {
		t.Run(status, func(t *testing.T) {
			tx := begin(t, pool)
			insertJob(t, tx, jobID)
			insertAttempt(t, tx)
			_, err := tx.Exec(t.Context(), `UPDATE job_attempts SET status = $1,
				finished_at = CASE WHEN $1 <> 'running' THEN clock_timestamp() END,
				error_class = CASE WHEN $1 IN ('failed', 'timed_out', 'lease_expired') THEN 'retryable' END
				WHERE job_id = $2`, status, jobID)
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestUniquenessAndForeignKeys(t *testing.T) {
	pool := newDatabase(t, true)
	tests := []struct{ name, setup, query, code string }{
		{"duplicate attempt", "", `INSERT INTO job_attempts SELECT * FROM job_attempts`, "23505"},
		{"duplicate generation", "", `INSERT INTO outbox (job_id, scheduling_generation) SELECT job_id, scheduling_generation FROM outbox`, "23505"},
		{"outbox missing parent", "", "UPDATE outbox SET job_id = '" + leaseToken + "'", "23503"},
		{"zero outbox generation", "", "UPDATE outbox SET scheduling_generation = 0", "23514"},
		{"duplicate idempotency key", "UPDATE jobs SET idempotency_key = id::text", "UPDATE jobs SET idempotency_key = 'same-key'", "23505"},
		{"retained history blocks deletion", "", "DELETE FROM jobs", "23503"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx := begin(t, pool)
			insertJob(t, tx, jobID)
			insertJob(t, tx, otherJobID)
			insertAttempt(t, tx)
			if _, err := tx.Exec(t.Context(), "INSERT INTO outbox (job_id, scheduling_generation) VALUES ($1, 1)", jobID); err != nil {
				t.Fatal(err)
			}
			if tt.setup != "" {
				if _, err := tx.Exec(t.Context(), tt.setup); err != nil {
					t.Fatal(err)
				}
			}
			_, err := tx.Exec(t.Context(), tt.query)
			requirePGError(t, err, tt.code)
		})
	}
}

func TestNullableAndCaseSensitiveIdempotencyKeys(t *testing.T) {
	pool := newDatabase(t, true)
	tx := begin(t, pool)
	insertJob(t, tx, jobID)
	insertJob(t, tx, otherJobID) // Both NULL keys are allowed.
	if _, err := tx.Exec(t.Context(), `UPDATE jobs SET idempotency_key =
		CASE WHEN id = $1 THEN 'Key' ELSE 'key' END`, jobID); err != nil {
		t.Fatal(err)
	}
}

func TestTransactionRollbackLeavesNoPartialRows(t *testing.T) {
	pool := newDatabase(t, true)
	for _, causeFailure := range []bool{false, true} {
		name := "explicit rollback"
		if causeFailure {
			name = "constraint failure aborts commit"
		}
		t.Run(name, func(t *testing.T) {
			tx := begin(t, pool)
			insertJob(t, tx, jobID)
			if _, err := tx.Exec(t.Context(), "INSERT INTO outbox (job_id, scheduling_generation) VALUES ($1, 1)", jobID); err != nil {
				t.Fatal(err)
			}
			if causeFailure {
				_, err := tx.Exec(t.Context(), "INSERT INTO outbox (job_id, scheduling_generation) VALUES ($1, 1)", jobID)
				requirePGError(t, err, "23505")
				if err := tx.Commit(t.Context()); !errors.Is(err, pgx.ErrTxCommitRollback) {
					t.Fatalf("commit of aborted transaction: %v", err)
				}
			} else if err := tx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
			var jobs, outbox int
			if err := pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM jobs),
				(SELECT count(*) FROM outbox)`).Scan(&jobs, &outbox); err != nil {
				t.Fatal(err)
			}
			if jobs != 0 || outbox != 0 {
				t.Fatalf("partial transaction persisted: jobs=%d outbox=%d", jobs, outbox)
			}
		})
	}
}

func insertAttempt(t *testing.T, tx pgx.Tx) {
	t.Helper()
	if _, err := tx.Exec(t.Context(), `INSERT INTO job_attempts
		(job_id, attempt_number, scheduling_generation, lease_token, worker_id, status)
		VALUES ($1, 1, 1, $2, 'test-worker', 'running')`, jobID, leaseToken); err != nil {
		t.Fatal(err)
	}
}
