package jobs

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"
)

// Submission limits. The database enforces the same byte limits.
const (
	MaxPayloadBytes        = 64 << 10
	MaxKindBytes           = 128
	MaxIdempotencyKeyBytes = 128
)

// FingerprintVersion identifies the fingerprint format below. Bump it only with a
// plan for comparing fingerprints stored under the old version.
const FingerprintVersion = 1

// Submission errors.
var (
	ErrPayloadTooLarge        = errors.New("payload too large")
	ErrInvalidKind            = errors.New("invalid job kind")
	ErrInvalidPriority        = errors.New("invalid priority")
	ErrInvalidRunAt           = errors.New("invalid run_at")
	ErrInvalidIdempotencyKey  = errors.New("invalid idempotency key")
	errPayloadRequired        = fmt.Errorf("%w: payload is required", ErrInvalidPayload)
	errPayloadInvalidEncoding = fmt.Errorf("%w: not valid UTF-8", ErrInvalidPayload)
)

// Submission is a request to enqueue one job.
type Submission struct {
	Queue   string          // empty means DefaultQueue
	Kind    string          // which handler runs the job
	Payload json.RawMessage // one JSON value, stored exactly as given
	// Priority orders claims within a queue; higher runs first. It must fit a SMALLINT.
	Priority int
	// RunAt delays the job until that time. The zero value means due when the job is
	// inserted, measured by PostgreSQL's clock.
	RunAt time.Time
	// MaxAttempts counts the first attempt. Nil means DefaultMaxAttempts.
	MaxAttempts *int
	// IdempotencyKey, when not empty, makes the submission safe to retry: a repeat
	// with the same key in the same queue returns the first job.
	IdempotencyKey string
}

// Normalized is a validated submission with defaults applied.
type Normalized struct {
	Queue          string
	Kind           string
	Payload        json.RawMessage
	Priority       int16
	RunAt          *time.Time // nil: due at insertion
	MaxAttempts    int
	IdempotencyKey *string // nil: no key
	Fingerprint    [sha256.Size]byte
}

// Normalize validates s, applies defaults, and computes its fingerprint.
func (s Submission) Normalize() (Normalized, error) {
	n := Normalized{Queue: s.Queue, Kind: s.Kind, Payload: s.Payload}
	if n.Queue == "" {
		n.Queue = DefaultQueue
	}
	if err := ValidateQueue(n.Queue); err != nil {
		return Normalized{}, err
	}
	if n.Kind == "" || len(n.Kind) > MaxKindBytes || !utf8.ValidString(n.Kind) {
		return Normalized{}, fmt.Errorf("%w: must be 1 to %d bytes of UTF-8", ErrInvalidKind, MaxKindBytes)
	}
	canonical, err := validatePayload(s.Payload)
	if err != nil {
		return Normalized{}, err
	}
	if s.Priority < math.MinInt16 || s.Priority > math.MaxInt16 {
		return Normalized{}, fmt.Errorf("%w: must be %d to %d (got %d)", ErrInvalidPriority, math.MinInt16, math.MaxInt16, s.Priority)
	}
	n.Priority = int16(s.Priority)
	if !s.RunAt.IsZero() {
		// PostgreSQL stores microseconds. Truncating first makes the fingerprint
		// describe the value that is actually stored.
		runAt := s.RunAt.UTC().Truncate(time.Microsecond)
		if runAt.Year() < 1 || runAt.Year() > 9999 {
			return Normalized{}, fmt.Errorf("%w: year %d is outside 1 to 9999", ErrInvalidRunAt, runAt.Year())
		}
		n.RunAt = &runAt
	}
	if n.MaxAttempts, err = ResolveMaxAttempts(s.MaxAttempts); err != nil {
		return Normalized{}, err
	}
	if s.IdempotencyKey != "" {
		if len(s.IdempotencyKey) > MaxIdempotencyKeyBytes || !utf8.ValidString(s.IdempotencyKey) {
			return Normalized{}, fmt.Errorf("%w: must be 1 to %d bytes of UTF-8", ErrInvalidIdempotencyKey, MaxIdempotencyKeyBytes)
		}
		key := s.IdempotencyKey
		n.IdempotencyKey = &key
	}
	n.Fingerprint = fingerprint(n, canonical)
	return n, nil
}

func validatePayload(payload json.RawMessage) ([]byte, error) {
	switch {
	case len(payload) == 0:
		return nil, errPayloadRequired
	case len(payload) > MaxPayloadBytes:
		return nil, fmt.Errorf("%w: %d bytes exceeds %d", ErrPayloadTooLarge, len(payload), MaxPayloadBytes)
	case !utf8.Valid(payload):
		return nil, errPayloadInvalidEncoding
	}
	return CanonicalJSON(payload)
}

// fingerprint hashes what the job will do: its kind, canonical payload, and
// effective options after defaults. A run_at that was not given is left out,
// because "now" differs on every retry. Queue and key are not included: they
// already define the scope in which fingerprints are compared.
func fingerprint(n Normalized, canonicalPayload []byte) [sha256.Size]byte {
	runAt := "null"
	if n.RunAt != nil {
		runAt = `"` + n.RunAt.Format("2006-01-02T15:04:05.000000Z") + `"`
	}
	kind, _ := json.Marshal(n.Kind)
	doc := fmt.Sprintf(`{"kind":%s,"max_attempts":%d,"payload":%s,"priority":%d,"run_at":%s}`,
		kind, n.MaxAttempts, canonicalPayload, n.Priority, runAt)
	return sha256.Sum256([]byte(doc))
}
