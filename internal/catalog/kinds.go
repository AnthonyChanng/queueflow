package catalog

import "encoding/json"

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
		var in AggregateInput
		if err := decodeStrict(payload, &in); err != nil {
			return err
		}
		if len(in.Numbers) == 0 || len(in.Numbers) > MaxAggregateNumbers {
			return invalid("numbers must hold 1 to %d integers", MaxAggregateNumbers)
		}
		return nil
	},
}

// DemoFlaky fails a set number of times before succeeding, to show retries.
var DemoFlaky = Kind{
	Name: "demo.flaky",
	Validate: func(payload json.RawMessage) error {
		var in FlakyInput
		if err := decodeStrict(payload, &in); err != nil {
			return err
		}
		if in.FailTimes == nil || *in.FailTimes < 0 || *in.FailTimes > MaxFlakyFailures {
			return invalid("fail_times must be an integer from 0 to %d", MaxFlakyFailures)
		}
		return nil
	},
}

// DemoSleep waits for a while, to simulate work.
var DemoSleep = Kind{
	Name: "demo.sleep",
	Validate: func(payload json.RawMessage) error {
		var in SleepInput
		if err := decodeStrict(payload, &in); err != nil {
			return err
		}
		if in.Millis == nil || *in.Millis < 0 || *in.Millis > MaxSleepMillis {
			return invalid("ms must be an integer from 0 to %d", MaxSleepMillis)
		}
		return nil
	},
}
