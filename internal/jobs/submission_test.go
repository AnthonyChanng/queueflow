package jobs_test

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

func valid() jobs.Submission {
	return jobs.Submission{Kind: "numbers.aggregate", Payload: json.RawMessage(`{"numbers":[1,2,3]}`)}
}

func TestNormalizeAppliesDefaults(t *testing.T) {
	n, err := valid().Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if n.Queue != jobs.DefaultQueue || n.Priority != 0 || n.RunAt != nil || n.MaxAttempts != jobs.DefaultMaxAttempts ||
		n.IdempotencyKey != nil || string(n.Payload) != `{"numbers":[1,2,3]}` {
		t.Fatalf("Normalize() = %+v", n)
	}
}

func TestNormalizeRejectsInvalidSubmissions(t *testing.T) {
	zero := 0
	tests := []struct {
		name    string
		modify  func(*jobs.Submission)
		wantErr error
	}{
		{"oversized queue", func(s *jobs.Submission) { s.Queue = strings.Repeat("q", 129) }, jobs.ErrInvalidQueue},
		{"missing kind", func(s *jobs.Submission) { s.Kind = "" }, jobs.ErrInvalidKind},
		{"oversized kind", func(s *jobs.Submission) { s.Kind = strings.Repeat("k", 129) }, jobs.ErrInvalidKind},
		{"kind with invalid UTF-8", func(s *jobs.Submission) { s.Kind = "a\xff" }, jobs.ErrInvalidKind},
		{"missing payload", func(s *jobs.Submission) { s.Payload = nil }, jobs.ErrInvalidPayload},
		{"malformed payload", func(s *jobs.Submission) { s.Payload = json.RawMessage(`{"a":`) }, jobs.ErrInvalidPayload},
		{"duplicate payload key", func(s *jobs.Submission) { s.Payload = json.RawMessage(`{"a":1,"a":2}`) }, jobs.ErrInvalidPayload},
		{"payload with invalid UTF-8", func(s *jobs.Submission) { s.Payload = json.RawMessage("\"\xff\"") }, jobs.ErrInvalidPayload},
		{"oversized payload", func(s *jobs.Submission) {
			s.Payload = json.RawMessage(`"` + strings.Repeat("x", jobs.MaxPayloadBytes) + `"`)
		}, jobs.ErrPayloadTooLarge},
		{"priority above SMALLINT", func(s *jobs.Submission) { s.Priority = 32768 }, jobs.ErrInvalidPriority},
		{"priority below SMALLINT", func(s *jobs.Submission) { s.Priority = -32769 }, jobs.ErrInvalidPriority},
		{"run_at past year 9999", func(s *jobs.Submission) { s.RunAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC) }, jobs.ErrInvalidRunAt},
		{"explicit zero attempts", func(s *jobs.Submission) { s.MaxAttempts = &zero }, jobs.ErrInvalidMaxAttempts},
		{"oversized key", func(s *jobs.Submission) { s.IdempotencyKey = strings.Repeat("é", 65) }, jobs.ErrInvalidIdempotencyKey},
		{"key with invalid UTF-8", func(s *jobs.Submission) { s.IdempotencyKey = "\xff" }, jobs.ErrInvalidIdempotencyKey},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := valid()
			tt.modify(&s)
			if _, err := s.Normalize(); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Normalize() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestFingerprintComparesMeaningNotSpelling(t *testing.T) {
	five, three := 5, 3
	runAt := time.Date(2030, 1, 2, 3, 4, 5, 123456789, time.FixedZone("UTC+2", 2*3600))
	base := valid()
	base.RunAt = runAt
	fp := func(modify func(*jobs.Submission)) string {
		t.Helper()
		s := base
		modify(&s)
		n, err := s.Normalize()
		if err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(n.Fingerprint[:])
	}
	same := fp(func(*jobs.Submission) {})

	equal := map[string]func(*jobs.Submission){
		"payload whitespace and key order": func(s *jobs.Submission) { s.Payload = json.RawMessage(` { "numbers" : [1, 2, 3] } `) },
		"explicit default attempts":        func(s *jobs.Submission) { s.MaxAttempts = &three },
		"same instant in another zone":     func(s *jobs.Submission) { s.RunAt = runAt.UTC() },
		"nanoseconds below PostgreSQL's":   func(s *jobs.Submission) { s.RunAt = runAt.Truncate(time.Microsecond) },
		"queue and key are scope, not content": func(s *jobs.Submission) {
			s.Queue, s.IdempotencyKey = "other", "key-1"
		},
	}
	for name, modify := range equal {
		if got := fp(modify); got != same {
			t.Errorf("%s: fingerprint changed", name)
		}
	}

	different := map[string]func(*jobs.Submission){
		"kind":                 func(s *jobs.Submission) { s.Kind = "numbers.sum" },
		"payload value":        func(s *jobs.Submission) { s.Payload = json.RawMessage(`{"numbers":[1,2,4]}`) },
		"array order":          func(s *jobs.Submission) { s.Payload = json.RawMessage(`{"numbers":[3,2,1]}`) },
		"number spelling":      func(s *jobs.Submission) { s.Payload = json.RawMessage(`{"numbers":[1.0,2,3]}`) },
		"priority":             func(s *jobs.Submission) { s.Priority = 1 },
		"max attempts":         func(s *jobs.Submission) { s.MaxAttempts = &five },
		"run_at":               func(s *jobs.Submission) { s.RunAt = runAt.Add(time.Microsecond) },
		"run_at omitted":       func(s *jobs.Submission) { s.RunAt = time.Time{} },
		"payload type changes": func(s *jobs.Submission) { s.Payload = json.RawMessage(`{"numbers":"1,2,3"}`) },
	}
	for name, modify := range different {
		if got := fp(modify); got == same {
			t.Errorf("%s: fingerprint did not change", name)
		}
	}
}

// The stored fingerprints are only comparable while version 1's format is
// unchanged. The golden value was computed outside Go from the documented
// format, so it checks the format as well as catching accidental changes:
//
//	printf '%s' '{"kind":"numbers.aggregate","max_attempts":3,"payload":{"numbers":[1,2,3]},"priority":2,"run_at":"2030-01-02T03:04:05.000006Z"}' | shasum -a 256
func TestFingerprintVersion1IsStable(t *testing.T) {
	s := valid()
	s.Priority = 2
	s.RunAt = time.Date(2030, 1, 2, 3, 4, 5, 6000, time.UTC)
	n, err := s.Normalize()
	if err != nil {
		t.Fatal(err)
	}
	const want = "f75ffc6544384ae59e8e7864c23eb900eb910f5106e13ffadc5ee1379ba7b865"
	if got := hex.EncodeToString(n.Fingerprint[:]); got != want || jobs.FingerprintVersion != 1 {
		t.Fatalf("version %d fingerprint = %s, want %s", jobs.FingerprintVersion, got, want)
	}
}
