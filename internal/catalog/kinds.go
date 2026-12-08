package catalog

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

// Payload limits for the built-in kinds.
const (
	MaxAggregateNumbers = 10_000
	MaxFlakyFailures    = 10
	MaxSleepMillis      = 60_000
)

// AggregateInput is the numbers.aggregate payload: {"numbers":[1,2,3]}.
type AggregateInput struct {
	Numbers []int64 `json:"numbers"`
}

// AggregateResult is the numbers.aggregate result.
type AggregateResult struct {
	Count int   `json:"count"`
	Sum   int64 `json:"sum"`
	Min   int64 `json:"min"`
	Max   int64 `json:"max"`
}

// FlakyInput is the demo.flaky payload: {"fail_times":2}. The job fails with a
// retryable error on its first fail_times attempts, then succeeds. It uses the
// persisted attempt number, so the behavior survives worker restarts.
type FlakyInput struct {
	FailTimes *int `json:"fail_times"`
}

// SleepInput is the demo.sleep payload: {"ms":150}. The job waits that long,
// stopping early if its context is cancelled. Tests and benchmarks use it to
// simulate work.
type SleepInput struct {
	Millis *int `json:"ms"`
}

// NumbersAggregate returns the count, sum, minimum, and maximum of up to 10,000
// integers. It is deterministic, so a retry gives the same result.
var NumbersAggregate = Kind{
	Name: "numbers.aggregate",
	Validate: func(payload json.RawMessage) error {
		_, err := decodeAggregate(payload)
		return err
	},
	Handle: func(_ context.Context, job jobs.Job) (json.RawMessage, error) {
		in, err := decodeAggregate(job.Payload)
		if err != nil {
			return nil, jobs.Permanent(err)
		}
		out := AggregateResult{Count: len(in.Numbers), Min: in.Numbers[0], Max: in.Numbers[0]}
		for _, n := range in.Numbers {
			if (n > 0 && out.Sum > math.MaxInt64-n) || (n < 0 && out.Sum < math.MinInt64-n) {
				return nil, jobs.Permanent(fmt.Errorf("the sum overflows a 64-bit integer"))
			}
			out.Sum += n
			out.Min, out.Max = min(out.Min, n), max(out.Max, n)
		}
		return json.Marshal(out)
	},
}

func decodeAggregate(payload json.RawMessage) (AggregateInput, error) {
	var in AggregateInput
	if err := decodeStrict(payload, &in); err != nil {
		return in, err
	}
	if len(in.Numbers) == 0 || len(in.Numbers) > MaxAggregateNumbers {
		return in, invalid("numbers must hold 1 to %d integers", MaxAggregateNumbers)
	}
	return in, nil
}

// DemoFlaky fails a set number of times before succeeding, to show retries.
var DemoFlaky = Kind{
	Name: "demo.flaky",
	Validate: func(payload json.RawMessage) error {
		_, err := decodeFlaky(payload)
		return err
	},
	Handle: func(_ context.Context, job jobs.Job) (json.RawMessage, error) {
		in, err := decodeFlaky(job.Payload)
		if err != nil {
			return nil, jobs.Permanent(err)
		}
		if job.Attempt <= *in.FailTimes {
			return nil, fmt.Errorf("planned failure on attempt %d of %d", job.Attempt, *in.FailTimes)
		}
		return json.Marshal(map[string]int{"attempt": job.Attempt})
	},
}

func decodeFlaky(payload json.RawMessage) (FlakyInput, error) {
	var in FlakyInput
	if err := decodeStrict(payload, &in); err != nil {
		return in, err
	}
	if in.FailTimes == nil || *in.FailTimes < 0 || *in.FailTimes > MaxFlakyFailures {
		return in, invalid("fail_times must be an integer from 0 to %d", MaxFlakyFailures)
	}
	return in, nil
}

// DemoSleep waits for a while, to simulate work. It returns early with the
// context's error when cancelled, as every handler should.
var DemoSleep = Kind{
	Name: "demo.sleep",
	Validate: func(payload json.RawMessage) error {
		_, err := decodeSleep(payload)
		return err
	},
	Handle: func(ctx context.Context, job jobs.Job) (json.RawMessage, error) {
		in, err := decodeSleep(job.Payload)
		if err != nil {
			return nil, jobs.Permanent(err)
		}
		timer := time.NewTimer(time.Duration(*in.Millis) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return json.Marshal(map[string]int{"slept_ms": *in.Millis})
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	},
}

func decodeSleep(payload json.RawMessage) (SleepInput, error) {
	var in SleepInput
	if err := decodeStrict(payload, &in); err != nil {
		return in, err
	}
	if in.Millis == nil || *in.Millis < 0 || *in.Millis > MaxSleepMillis {
		return in, invalid("ms must be an integer from 0 to %d", MaxSleepMillis)
	}
	return in, nil
}
