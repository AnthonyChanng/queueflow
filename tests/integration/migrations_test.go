//go:build integration

package integration_test

import (
	"testing"

	"github.com/anthonychanng/queueflow/migrations"
)

// allMigrations is the number of numbered SQL files in migrations/.
const allMigrations = 3

func TestMigrationsApplyAndRerun(t *testing.T) {
	pool := newDatabase(t, false)
	if count, err := migrations.Up(t.Context(), pool); err != nil || count != allMigrations {
		t.Fatalf("first migration: count=%d error=%v", count, err)
	}
	tx := begin(t, pool)
	insertJob(t, tx, jobID)
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if count, err := migrations.Up(t.Context(), pool); err != nil || count != 0 {
		t.Fatalf("repeat migration: count=%d error=%v", count, err)
	}
	var count int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM jobs").Scan(&count); err != nil || count != 1 {
		t.Fatalf("existing jobs after rerun: count=%d error=%v", count, err)
	}
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM goose_db_version
		WHERE version_id BETWEEN 1 AND $1 AND is_applied`, allMigrations).Scan(&count); err != nil || count != allMigrations {
		t.Fatalf("applied version records: count=%d error=%v", count, err)
	}
}

func TestFailedMigrationRollsBackDDL(t *testing.T) {
	pool := newDatabase(t, false)
	// Force failure after jobs and job_attempts have been created in the migration.
	if _, err := pool.Exec(t.Context(), "CREATE TABLE outbox (marker BOOLEAN)"); err != nil {
		t.Fatal(err)
	}
	_, err := migrations.Up(t.Context(), pool)
	requirePGError(t, err, "42P07") // duplicate_table
	var partialTables int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_name IN ('jobs', 'job_attempts')`).Scan(&partialTables); err != nil {
		t.Fatal(err)
	}
	if partialTables != 0 {
		t.Fatalf("failed migration left %d partial tables", partialTables)
	}
	var appliedVersions int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM goose_db_version
		WHERE version_id = 1 AND is_applied`).Scan(&appliedVersions); err != nil || appliedVersions != 0 {
		t.Fatalf("failed migration recorded: count=%d error=%v", appliedVersions, err)
	}
	if _, err := pool.Exec(t.Context(), "DROP TABLE outbox"); err != nil {
		t.Fatal(err)
	}
	if count, err := migrations.Up(t.Context(), pool); err != nil || count != allMigrations {
		t.Fatalf("migration after removing failure: count=%d error=%v", count, err)
	}
}

func TestConcurrentMigrations(t *testing.T) {
	pool := newDatabase(t, false)
	type result struct {
		count int
		err   error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			count, err := migrations.Up(t.Context(), pool)
			results <- result{count, err}
		}()
	}
	close(start)
	// Receive both results before reporting failures, so cleanup cannot race a runner.
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || first.count+second.count != allMigrations {
		t.Fatalf("concurrent migration results: %+v, %+v", first, second)
	}
}

func TestSchemasAreIsolated(t *testing.T) {
	first := newDatabase(t, true)
	second := newDatabase(t, true)
	tx := begin(t, first)
	insertJob(t, tx, jobID)
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := second.QueryRow(t.Context(), "SELECT count(*) FROM jobs").Scan(&count); err != nil || count != 0 {
		t.Fatalf("second schema sees first schema's data: count=%d error=%v", count, err)
	}
}
