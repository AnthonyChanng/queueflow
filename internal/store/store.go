package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrLeaseLost means the caller no longer owns the attempt. The job is no longer
// running, a newer attempt holds it, or the lease expired. Nothing was changed.
// The worker must not retry the finalization.
var ErrLeaseLost = errors.New("lease lost")

// Lease identifies one claimed attempt. The token, not a worker ID, authorizes
// finalization: each claim gets a fresh random token, so an older attempt of the
// same job cannot match it.
type Lease struct {
	JobID string
	Token string
}

// Store performs job state transitions in PostgreSQL. Each method is one short
// transaction that never waits for handler code.
type Store struct {
	pool    *pgxpool.Pool
	backoff jobs.Backoff
	notify  bool
}

// Option configures a Store.
type Option func(*Store)

// WithNotify makes every new job send a PostgreSQL notification on NotifyChannel,
// with the job's queue as the payload, when its insert commits. Workers that
// listen claim it at once instead of at their next poll. Notifications are only a
// hint: a worker that misses one still finds the job by polling.
func WithNotify() Option {
	return func(s *Store) { s.notify = true }
}

// New returns a Store that schedules retries with backoff. The caller owns pool.
func New(pool *pgxpool.Pool, backoff jobs.Backoff, opts ...Option) (*Store, error) {
	if pool == nil {
		return nil, errors.New("store: nil pool")
	}
	if err := backoff.Validate(); err != nil {
		return nil, err
	}
	s := &Store{pool: pool, backoff: backoff}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// inTx runs fn in a transaction and commits if it returns nil. A commit error can
// be ambiguous: the transaction may have committed before the connection failed.
// The caller must treat that outcome as unknown until durable state resolves it.
func (s *Store) inTx(ctx context.Context, fn func(pgx.Tx) error) (err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		if err == nil {
			return
		}
		// Use a fresh deadline: ctx may be cancelled, and rollback must still release
		// the row lock. If it fails, pgx closes the connection, which also releases it.
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if rbErr := tx.Rollback(rollbackCtx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			err = errors.Join(err, fmt.Errorf("roll back: %w", rbErr))
		}
	}()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}
