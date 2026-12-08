package jobs

import (
	"context"
	"encoding/json"
	"errors"
)

// Job is what a handler receives. Attempt is the persisted attempt number,
// starting at 1. Use the job ID, not the attempt number, to build keys for
// external effects that must not repeat across retries.
type Job struct {
	ID          string
	Kind        string
	Payload     json.RawMessage
	Attempt     int
	MaxAttempts int
}

// Handler runs one attempt of a job. It returns a JSON result, or an error.
// Errors are retryable unless wrapped with Permanent.
//
// The context is cancelled if the worker loses the lease or shuts down. A
// handler must pass it to its I/O and check it in long loops. Cancellation is a
// request: Go cannot stop a handler that ignores it.
type Handler func(ctx context.Context, job Job) (json.RawMessage, error)

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent marks err as not worth retrying, such as invalid input. The job
// becomes dead at once, whatever attempts remain.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether err, or any error it wraps, was marked Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}
