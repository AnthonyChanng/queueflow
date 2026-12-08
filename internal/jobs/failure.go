package jobs

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// ErrorClass says whether a failed attempt may be retried.
type ErrorClass string

const (
	// ErrorRetryable failures retry with backoff until max_attempts is used up.
	ErrorRetryable ErrorClass = "retryable"
	// ErrorPermanent failures end the job at once, whatever attempts remain.
	ErrorPermanent ErrorClass = "permanent"
)

// ErrInvalidErrorClass identifies a value that is neither retryable nor permanent.
var ErrInvalidErrorClass = errors.New("invalid error class")

// Validate checks that c is a known class.
func (c ErrorClass) Validate() error {
	switch c {
	case ErrorRetryable, ErrorPermanent:
		return nil
	default:
		return fmt.Errorf("%w: %q", ErrInvalidErrorClass, c)
	}
}

// Stored error text limits. The database enforces the summary limit; the code
// limit is applied here so a handler cannot write an unbounded value.
const (
	MaxErrorSummaryBytes = 4096
	MaxErrorCodeBytes    = 128
)

// CleanErrorText makes handler error text safe to store: invalid UTF-8 becomes
// U+FFFD, NUL bytes (which PostgreSQL text rejects) are removed, and the result is
// cut to at most maxBytes without splitting a character. A failure must never
// be lost because its message could not be stored.
func CleanErrorText(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "�")
	s = strings.ReplaceAll(s, "\x00", "")
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
