// Package store owns PostgreSQL access and its operation bounds.
package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultMaxConns is the pool size Open uses.
const DefaultMaxConns = 4

// Open validates the connection configuration and verifies connectivity. The caller
// owns the pool and must close it after all database work has finished.
func Open(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	return OpenSized(ctx, databaseURL, DefaultMaxConns)
}

// OpenSized is Open with a pool of at most maxConns connections. A worker needs one
// per concurrent handler, for heartbeats and finalization, plus its claimer,
// listener, and recovery loop.
func OpenSized(ctx context.Context, databaseURL string, maxConns int32) (*pgxpool.Pool, error) {
	if maxConns < 1 {
		return nil, fmt.Errorf("pool size must be at least 1 (got %d)", maxConns)
	}
	if strings.TrimSpace(databaseURL) == "" {
		return nil, errors.New("DATABASE_URL is required")
	}
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		// A malformed URL can defeat the driver's best-effort password redaction.
		return nil, errors.New("DATABASE_URL is not a valid PostgreSQL connection string")
	}
	config.MaxConns = maxConns
	config.MinConns = 0
	config.ConnConfig.ConnectTimeout = 5 * time.Second
	config.ConnConfig.RuntimeParams["timezone"] = "UTC"
	config.ConnConfig.RuntimeParams["statement_timeout"] = "10s"
	config.ConnConfig.RuntimeParams["lock_timeout"] = "5s"
	config.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "15s"

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	return pool, nil
}
