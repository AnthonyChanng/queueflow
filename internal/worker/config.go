package worker

import (
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/metrics"
	"github.com/anthonychanng/queueflow/internal/store"
)

// Defaults for a zero Config field.
const (
	DefaultConcurrency  = 4
	DefaultLease        = 30 * time.Second
	DefaultPollInterval = time.Second
	DefaultReapInterval = 5 * time.Second
	DefaultReapBatch    = 100
	DefaultDrainTimeout = 10 * time.Second

	// MinLease keeps the heartbeat interval, a third of the lease, at 100ms or more.
	MinLease = 300 * time.Millisecond
	// MaxConcurrency bounds the handlers one worker runs at once.
	MaxConcurrency = 1000
)

// ErrInvalidConfig identifies an unusable Config.
var ErrInvalidConfig = errors.New("invalid worker config")

// Config controls one worker. Zero fields take the defaults above.
type Config struct {
	Queue    string // the queue to claim from; default "default"
	WorkerID string // recorded on each attempt; default host-pid-random

	// Concurrency is how many handlers run at once. Size the pgx pool to at least
	// Concurrency + 3: each handler heartbeats and finalizes on its own connection,
	// and the claim loop, the listener, and lease recovery need one each.
	Concurrency int
	BatchSize   int // most jobs per claim; default Concurrency, at most store.MaxClaimBatch

	// Lease is how long a claim owns a job without a heartbeat. Heartbeats run every
	// Lease/3. A job whose worker crashed is retried after its lease expires and
	// the next recovery pass runs, so this trades crash recovery time against
	// heartbeat traffic.
	Lease time.Duration
	// PollInterval is how long an idle worker waits before claiming again. With
	// Notify, a new job wakes it sooner; polling still finds retries that become
	// due and jobs whose notification was lost.
	PollInterval time.Duration
	// ReapInterval is how often this worker recovers expired leases. Every worker
	// does this; SKIP LOCKED keeps them from repeating each other's work.
	ReapInterval time.Duration
	ReapBatch    int // most leases recovered per statement
	// DrainTimeout is how long shutdown waits for running handlers before it
	// cancels them and releases their jobs.
	DrainTimeout time.Duration

	// Notify listens for new-job notifications. The enqueuing Store needs
	// store.WithNotify for them to be sent.
	Notify bool
	Logger *slog.Logger
	// Metrics is where the worker registers its metrics. Nil means they are
	// collected but never exposed. Workers in one process may share a registry;
	// those on the same queue then add to the same series.
	Metrics *metrics.Registry
	// OnClaim, if set, is called after every claim that PostgreSQL answered, with
	// how long the call took and how many jobs it returned. It runs on the claim
	// loop, so it must return at once. The benchmark uses it to time claims
	// exactly; the claim batch size histogram is the operator's view.
	OnClaim func(elapsed time.Duration, jobs int)
}

func (c Config) withDefaults() (Config, error) {
	if c.Queue == "" {
		c.Queue = jobs.DefaultQueue
	}
	if c.WorkerID == "" {
		c.WorkerID = defaultWorkerID()
	}
	c.Concurrency = orDefault(c.Concurrency, DefaultConcurrency)
	c.BatchSize = orDefault(c.BatchSize, min(c.Concurrency, store.MaxClaimBatch))
	c.Lease = orDefault(c.Lease, DefaultLease)
	c.PollInterval = orDefault(c.PollInterval, DefaultPollInterval)
	c.ReapInterval = orDefault(c.ReapInterval, DefaultReapInterval)
	c.ReapBatch = orDefault(c.ReapBatch, DefaultReapBatch)
	c.DrainTimeout = orDefault(c.DrainTimeout, DefaultDrainTimeout)
	if c.Logger == nil {
		c.Logger = slog.Default()
	}

	if err := jobs.ValidateQueue(c.Queue); err != nil {
		return c, err
	}
	switch {
	case c.Concurrency < 1 || c.Concurrency > MaxConcurrency:
		return c, fmt.Errorf("%w: concurrency must be 1 to %d (got %d)", ErrInvalidConfig, MaxConcurrency, c.Concurrency)
	case c.BatchSize < 1 || c.BatchSize > store.MaxClaimBatch:
		return c, fmt.Errorf("%w: batch size must be 1 to %d (got %d)", ErrInvalidConfig, store.MaxClaimBatch, c.BatchSize)
	case c.Lease < MinLease:
		return c, fmt.Errorf("%w: lease must be at least %s (got %s)", ErrInvalidConfig, MinLease, c.Lease)
	case c.PollInterval <= 0 || c.ReapInterval <= 0 || c.DrainTimeout < 0:
		return c, fmt.Errorf("%w: poll and recovery intervals must be positive, and the drain timeout not negative", ErrInvalidConfig)
	case c.ReapBatch < 1 || c.ReapBatch > store.MaxRecoverBatch:
		return c, fmt.Errorf("%w: recovery batch must be 1 to %d (got %d)", ErrInvalidConfig, store.MaxRecoverBatch, c.ReapBatch)
	}
	return c, nil
}

func orDefault[T int | time.Duration](v, def T) T {
	if v == 0 {
		return def
	}
	return v
}

// defaultWorkerID names the process. The random suffix tells apart two workers
// that reuse a PID, such as containers that each start as PID 1.
func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown-host"
	}
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), rand.Text()[:8])
}
