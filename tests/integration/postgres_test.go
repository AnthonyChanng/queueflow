//go:build integration

package integration_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/anthonychanng/queueflow/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	jobID      = "00000000-0000-4000-8000-000000000001"
	otherJobID = "00000000-0000-4000-8000-000000000002"
	leaseToken = "00000000-0000-4000-8000-000000000003"
)

func TestMain(m *testing.M) {
	if os.Getenv("QUEUEFLOW_TEST_DATABASE_URL") == "" {
		fmt.Fprintln(os.Stderr, "QUEUEFLOW_TEST_DATABASE_URL is required; start PostgreSQL as described in README.md")
		os.Exit(1)
	}
	os.Exit(m.Run())
}

// Each test gets a new schema and connection pool. No test truncates shared data.
func newDatabase(t *testing.T, migrate bool) *pgxpool.Pool {
	t.Helper()
	connectionURL := os.Getenv("QUEUEFLOW_TEST_DATABASE_URL")
	admin, err := store.Open(t.Context(), connectionURL)
	if err != nil {
		t.Fatalf("integration PostgreSQL must be available: %v", err)
	}
	t.Cleanup(admin.Close)
	var random [12]byte
	if _, err := rand.Read(random[:]); err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("qf_test_%x", random)
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(t.Context(), "CREATE SCHEMA "+identifier); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+identifier+" CASCADE"); err != nil {
			t.Errorf("clean up test schema: %v", err)
		}
	})
	u, err := url.Parse(connectionURL)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("QUEUEFLOW_TEST_DATABASE_URL must be a postgres:// or postgresql:// URL")
	}
	query := u.Query()
	query.Set("search_path", schema)
	u.RawQuery = query.Encode()
	pool, err := store.Open(t.Context(), u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if migrate {
		if _, err := migrations.Up(t.Context(), pool); err != nil {
			t.Fatal(err)
		}
	}
	return pool
}

func begin(t *testing.T, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// Test cancellation must not prevent releasing transaction locks.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			t.Errorf("roll back test transaction: %v", err)
		}
	})
	return tx
}

func insertJob(t *testing.T, tx pgx.Tx, id string) {
	t.Helper()
	if _, err := tx.Exec(t.Context(), `
		INSERT INTO jobs (id, kind, payload, request_fingerprint, fingerprint_version)
		VALUES ($1, 'numbers.aggregate', '{"numbers":[1,2,3]}', $2, 1)`, id, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
}

func requirePGError(t *testing.T, err error, code string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Fatalf("PostgreSQL error = %v, want SQLSTATE %s", err, code)
	}
}

// requireConstraint also checks which rule failed. CHECK constraints and the
// transition triggers both use SQLSTATE 23514.
func requireConstraint(t *testing.T, err error, code, constraint string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code || pgErr.ConstraintName != constraint {
		t.Fatalf("PostgreSQL error = %v, want SQLSTATE %s from %s", err, code, constraint)
	}
}
