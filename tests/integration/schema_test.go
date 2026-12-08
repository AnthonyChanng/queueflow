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
		{"cancelled without finish", "status = 'cancelled'", "23514"},
		{"empty queue", "queue = ''", "23514"},
		{"long queue in bytes", "queue = repeat('é', 65)", "23514"},
		{"missing queue", "queue = NULL", "23502"},
		{"missing priority", "priority = NULL", "23502"},
		{"priority out of range", "priority = 32768", "22003"},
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

// Legal transitions as SET clauses. Fixtures reach each state through these,
// because the transition trigger rejects shortcuts such as queued to succeeded.
const (
	setRunning   = `status = 'running', attempts = attempts + 1, lease_token = gen_random_uuid(), lease_expires_at = clock_timestamp() + interval '45 seconds'`
	setSucceeded = `status = 'succeeded', lease_token = NULL, lease_expires_at = NULL, finished_at = clock_timestamp()`
	setDead      = `status = 'dead', lease_token = NULL, lease_expires_at = NULL, finished_at = clock_timestamp()`
	setRequeued  = `status = 'queued', lease_token = NULL, lease_expires_at = NULL`
	setCancelled = `status = 'cancelled', finished_at = clock_timestamp()`
)

// setJob applies a fixed test fixture, never external input, to the jobID row.
func setJob(t *testing.T, tx pgx.Tx, set string) error {
	t.Helper()
	_, err := tx.Exec(t.Context(), "UPDATE jobs SET "+set+" WHERE id = $1", jobID)
	return err
}

func TestValidJobStates(t *testing.T) {
	pool := newDatabase(t, true)
	tests := []struct {
		name string
		path []string
	}{
		{"queued", nil},
		{"running", []string{setRunning}},
		{"succeeded", []string{setRunning, setSucceeded}},
		{"dead", []string{setRunning, setDead}},
		{"queued for retry", []string{setRunning, setRequeued}},
		{"retried then succeeded", []string{setRunning, setRequeued, setRunning, setSucceeded}},
		{"cancelled before running", []string{setCancelled}},
		{"cancelled while waiting to retry", []string{setRunning, setRequeued, setCancelled}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx := begin(t, pool)
			insertJob(t, tx, jobID)
			for _, set := range tt.path {
				if err := setJob(t, tx, set); err != nil {
					t.Fatalf("SET %s: %v", set, err)
				}
			}
		})
	}
}

func TestJobDefaultsAndAcceptedBounds(t *testing.T) {
	pool := newDatabase(t, true)
	tx := begin(t, pool)
	insertJob(t, tx, jobID)
	var status, queue string
	var attempts, limit, generation, priority int
	if err := tx.QueryRow(t.Context(), `SELECT status, attempts, max_attempts, scheduling_generation, queue, priority
		FROM jobs WHERE id = $1`, jobID).Scan(&status, &attempts, &limit, &generation, &queue, &priority); err != nil {
		t.Fatal(err)
	}
	if status != "queued" || attempts != 0 || limit != 3 || generation != 1 || queue != "default" || priority != 0 {
		t.Fatalf("unexpected defaults: status=%s attempts=%d limit=%d generation=%d queue=%s priority=%d",
			status, attempts, limit, generation, queue, priority)
	}
	for _, limit := range []int{1, 10} {
		if _, err := tx.Exec(t.Context(), "UPDATE jobs SET max_attempts = $1, attempts = $1 WHERE id = $2", limit, jobID); err != nil {
			t.Fatal(err)
		}
	}
	// Check exact byte limits and JSON numeric preservation, as well as rejection.
	// The job already has attempts = max_attempts = 10, so it moves to running
	// without counting another attempt, then to succeeded.
	if err := setJob(t, tx, `status = 'running', lease_token = gen_random_uuid(),
		lease_expires_at = clock_timestamp() + interval '45 seconds'`); err != nil {
		t.Fatal(err)
	}
	payload := `{"whole":9007199254740993,"decimal":1.0}`
	if _, err := tx.Exec(t.Context(), `UPDATE jobs SET payload = $1,
		idempotency_key = repeat('é', 64), last_error = repeat('x', 4096), queue = repeat('é', 64),
		status = 'succeeded', lease_token = NULL, lease_expires_at = NULL,
		finished_at = clock_timestamp(), result = to_json(repeat('x', 65534))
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
		{"duplicate idempotency key", "UPDATE jobs SET idempotency_key = id::text", "UPDATE jobs SET idempotency_key = 'same-key'", "23505"},
		{"retained history blocks deletion", "", "DELETE FROM jobs", "23503"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx := begin(t, pool)
			insertJob(t, tx, jobID)
			insertJob(t, tx, otherJobID)
			insertAttempt(t, tx)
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
			insertAttempt(t, tx)
			if causeFailure {
				_, err := tx.Exec(t.Context(), "INSERT INTO job_attempts SELECT * FROM job_attempts")
				requirePGError(t, err, "23505")
				if err := tx.Commit(t.Context()); !errors.Is(err, pgx.ErrTxCommitRollback) {
					t.Fatalf("commit of aborted transaction: %v", err)
				}
			} else if err := tx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
			var jobs, attempts int
			if err := pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM jobs),
				(SELECT count(*) FROM job_attempts)`).Scan(&jobs, &attempts); err != nil {
				t.Fatal(err)
			}
			if jobs != 0 || attempts != 0 {
				t.Fatalf("partial transaction persisted: jobs=%d attempts=%d", jobs, attempts)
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
