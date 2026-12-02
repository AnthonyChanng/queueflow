// Package jobs defines QueueFlow's job policies independently of storage and transport.
package jobs

import (
	"errors"
	"fmt"
)

// Status is a job's durable lifecycle state. A delayed retry remains queued.
type Status string

const (
	StatusQueued    Status = "queued"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusDead      Status = "dead"
)

// ErrInvalidStatus identifies a value outside the job lifecycle.
var ErrInvalidStatus = errors.New("invalid job status")

// Validate checks the state value, not whether a transition to it is permitted.
// Transitions will require database transactions when persistence is introduced.
func (s Status) Validate() error {
	switch s {
	case StatusQueued, StatusRunning, StatusSucceeded, StatusDead:
		return nil
	default:
		return fmt.Errorf("%w: %q", ErrInvalidStatus, s)
	}
}
