// Package migrations embeds and applies QueueFlow's numbered SQL migrations.
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"time"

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
