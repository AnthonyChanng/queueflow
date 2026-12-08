package worker

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
)

func TestConfigDefaults(t *testing.T) {
	c, err := Config{}.withDefaults()
	if err != nil {
		t.Fatal(err)
	}
	if c.Queue != jobs.DefaultQueue || c.Concurrency != DefaultConcurrency || c.BatchSize != DefaultConcurrency ||
		c.Lease != DefaultLease || c.PollInterval != DefaultPollInterval || c.ReapInterval != DefaultReapInterval ||
		c.ReapBatch != DefaultReapBatch || c.DrainTimeout != DefaultDrainTimeout || c.Logger == nil {
		t.Fatalf("defaults = %+v", c)
	}
	if c.WorkerID == "" || strings.Count(c.WorkerID, "-") < 2 {
		t.Fatalf("worker ID = %q, want host-pid-random", c.WorkerID)
	}
	if other, _ := (Config{}).withDefaults(); other.WorkerID == c.WorkerID {
		t.Fatal("two workers in one process got the same default ID")
	}
	// A large concurrency does not push the default batch past the claim limit.
	if c, err := (Config{Concurrency: 500}).withDefaults(); err != nil || c.BatchSize != store.MaxClaimBatch {
		t.Fatalf("batch for concurrency 500 = %d, %v", c.BatchSize, err)
	}
}

func TestConfigRejectsInvalidValues(t *testing.T) {
	tests := map[string]Config{
		"queue too long":        {Queue: strings.Repeat("q", jobs.MaxQueueBytes+1)},
		"negative concurrency":  {Concurrency: -1},
		"concurrency too large": {Concurrency: MaxConcurrency + 1},
		"batch too large":       {BatchSize: store.MaxClaimBatch + 1},
		"lease too short":       {Lease: MinLease - time.Millisecond},
		"negative poll":         {PollInterval: -time.Second},
		"negative drain":        {DrainTimeout: -time.Second},
		"recovery batch":        {ReapBatch: store.MaxRecoverBatch + 1},
	}
	for name, cfg := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := cfg.withDefaults()
			if !errors.Is(err, ErrInvalidConfig) && !errors.Is(err, jobs.ErrInvalidQueue) {
				t.Fatalf("error = %v, want a config error", err)
			}
		})
	}
}
