package jobs

import (
	"errors"
	"fmt"
)

// DefaultQueue is the queue a job joins when none is named.
const DefaultQueue = "default"

// MaxQueueBytes matches the database constraint on jobs.queue.
const MaxQueueBytes = 128

// ErrInvalidQueue identifies an empty or oversized queue name.
var ErrInvalidQueue = errors.New("invalid queue name")

// ValidateQueue checks a queue name's length. Names compare byte for byte.
func ValidateQueue(name string) error {
	if name == "" || len(name) > MaxQueueBytes {
		return fmt.Errorf("%w: must be 1 to %d bytes (got %d)", ErrInvalidQueue, MaxQueueBytes, len(name))
	}
	return nil
}
