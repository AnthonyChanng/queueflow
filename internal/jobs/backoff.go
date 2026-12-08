package jobs

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// Default retry backoff bounds.
const (
	DefaultBackoffBase = time.Second
	DefaultBackoffCap  = 10 * time.Minute
)

// ErrInvalidBackoff identifies a retry policy with unusable bounds.
var ErrInvalidBackoff = errors.New("invalid backoff")

// Backoff computes full-jitter exponential retry delays:
//
//	delay = random[0, 1) × min(Cap, Base × 2^attempts)
//
// where attempts counts the attempts made so far. Full jitter spreads out jobs
// that failed together, such as when a dependency went down. The cost is that a
// retry sometimes runs almost at once.
type Backoff struct {
	Base time.Duration
	Cap  time.Duration
	// Random returns a value in [0, 1). Nil uses math/rand/v2, which is safe for
	// concurrent use. Tests inject a fixed value to check the bounds.
	Random func() float64
}

// DefaultBackoff returns the policy with a 1 second base and a 10 minute cap.
func DefaultBackoff() Backoff {
	return Backoff{Base: DefaultBackoffBase, Cap: DefaultBackoffCap}
}

// Validate requires 0 < Base <= Cap.
func (b Backoff) Validate() error {
	if b.Base <= 0 || b.Cap < b.Base {
		return fmt.Errorf("%w: need 0 < base <= cap (base=%s, cap=%s)", ErrInvalidBackoff, b.Base, b.Cap)
	}
	return nil
}

// Ceiling returns min(Cap, Base × 2^attempts), the largest delay Delay can return.
// It stops doubling at Cap, so a large attempt count cannot overflow.
func (b Backoff) Ceiling(attempts int) time.Duration {
	ceiling := b.Base
	for range attempts {
		if ceiling > b.Cap-ceiling { // 2 × ceiling > Cap, written so it cannot overflow
			return b.Cap
		}
		ceiling *= 2
	}
	return min(ceiling, b.Cap)
}

// Delay returns how long to wait before the next attempt, given the number of
// attempts made so far. The result is between 0 and Ceiling(attempts).
func (b Backoff) Delay(attempts int) time.Duration {
	random := rand.Float64
	if b.Random != nil {
		random = b.Random
	}
	return time.Duration(random() * float64(b.Ceiling(attempts)))
}
