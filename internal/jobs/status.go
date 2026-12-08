// Package jobs defines QueueFlow's job policies independently of storage and transport.
package jobs

import (
	"errors"
	"fmt"
)

// Status is a job's durable lifecycle state. A delayed retry remains queued.
// Succeeded, dead, and cancelled are final.
type Status string

const (
	StatusQueued    Status = "queued"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusDead      Status = "dead"
	StatusCancelled Status = "cancelled"
)

// ErrInvalidStatus identifies a value outside the job lifecycle.
var ErrInvalidStatus = errors.New("invalid job status")

// Validate checks the state value, not whether a transition to it is permitted.
// A database trigger enforces transitions (migration 00002).
func (s Status) Validate() error {
	switch s {
	case StatusQueued, StatusRunning, StatusSucceeded, StatusDead, StatusCancelled:
		return nil
	default:
		return fmt.Errorf("%w: %q", ErrInvalidStatus, s)
	}
}
