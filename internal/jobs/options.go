package jobs

import (
	"errors"
	"fmt"
)

const (
	DefaultMaxAttempts = 3
	MinAttempts        = 1
	MaxAttempts        = 10
)

// ErrInvalidMaxAttempts identifies an explicit attempt limit outside the allowed range.
var ErrInvalidMaxAttempts = errors.New("invalid max_attempts")

// ResolveMaxAttempts applies the default or validates an explicit attempt limit.
// The limit includes the first attempt. nil means omitted; a pointer to zero
// means explicitly supplied zero and must fail instead of receiving the default.
func ResolveMaxAttempts(requested *int) (int, error) {
	if requested == nil {
		return DefaultMaxAttempts, nil
	}

	if *requested < MinAttempts || *requested > MaxAttempts {
		return 0, fmt.Errorf("%w: must be between %d and %d (got %d)",
			ErrInvalidMaxAttempts, MinAttempts, MaxAttempts, *requested)
	}

	return *requested, nil
}
