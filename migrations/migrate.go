// Package migrations embeds and applies QueueFlow's numbered SQL migrations.
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

//go:embed *.sql
var files embed.FS

// Up applies pending migrations and returns how many were applied. Goose records
// each version in the same transaction as its SQL. An applied file is immutable:
// add a new numbered migration for corrections. The caller still owns the pool.
func Up(ctx context.Context, pool *pgxpool.Pool) (applied int, retErr error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// Goose uses database/sql; this adapter shares the native pgx pool.
	db := stdlib.OpenDBFromPool(pool)
	defer func() {
		if err := db.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close migration adapter: %w", err))
		}
	}()
	// Serialize independent migration commands, including version-table creation.
	locker, err := lock.NewPostgresSessionLocker(
		lock.WithLockTimeout(1, 10), lock.WithUnlockTimeout(1, 5),
	)
	if err != nil {
		return 0, fmt.Errorf("configure migration lock: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, files,
		goose.WithSessionLocker(boundedLocker{locker}), goose.WithDisableGlobalRegistry(true),
	)
	if err != nil {
		return 0, fmt.Errorf("configure migrations: %w", err)
	}
	results, err := provider.Up(ctx)
	if err != nil {
		return len(results), fmt.Errorf("apply migrations: %w", err)
	}
	return len(results), nil
}

// ErrSchemaBehind means the database lacks migrations this binary embeds.
var ErrSchemaBehind = errors.New("database schema is behind this binary")

// LatestVersion returns the highest migration version embedded in this binary,
// read from the numeric prefix of each file name.
func LatestVersion() (int64, error) {
	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		return 0, err
	}
	var latest int64
	for _, name := range names {
		prefix, _, _ := strings.Cut(name, "_")
		version, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("migration %s: version prefix: %w", name, err)
		}
		latest = max(latest, version)
	}
	return latest, nil
}

// CheckCurrent returns ErrSchemaBehind unless the database has applied every
// migration this binary embeds. A newer database is accepted: migrations add,
// and code written for an older schema keeps working until a migration says
// otherwise. A database with no version table counts as version 0.
func CheckCurrent(ctx context.Context, pool *pgxpool.Pool) error {
	want, err := LatestVersion()
	if err != nil {
		return err
	}
	var applied int64
	err = pool.QueryRow(ctx, `SELECT coalesce(max(version_id), 0) FROM goose_db_version WHERE is_applied`).Scan(&applied)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" { // undefined_table: never migrated
		applied, err = 0, nil
	}
	if err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}
	if applied < want {
		return fmt.Errorf("%w: database has version %d, binary needs %d", ErrSchemaBehind, applied, want)
	}
	return nil
}

type boundedLocker struct {
	lock.SessionLocker
}

func (l boundedLocker) SessionUnlock(ctx context.Context, conn *sql.Conn) error {
	// Goose detaches cleanup from caller cancellation; restore a deadline so a
	// lost connection cannot leave migration shutdown waiting indefinitely.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return l.SessionLocker.SessionUnlock(ctx, conn)
}
