package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

// These requests are rejected before any database call, so a Store without a
// pool is enough. A nil-pool dereference would mean validation was skipped.

func TestClaimRejectsInvalidRequests(t *testing.T) {
	valid := ClaimRequest{Queue: "default", Limit: 10, WorkerID: "worker-1", Lease: time.Minute}
	tests := []struct {
		name    string
		modify  func(*ClaimRequest)
		wantErr error
	}{
		{"empty queue", func(r *ClaimRequest) { r.Queue = "" }, jobs.ErrInvalidQueue},
		{"oversized queue", func(r *ClaimRequest) { r.Queue = strings.Repeat("q", 129) }, jobs.ErrInvalidQueue},
		{"zero limit", func(r *ClaimRequest) { r.Limit = 0 }, ErrInvalidClaim},
		{"limit over the batch bound", func(r *ClaimRequest) { r.Limit = MaxClaimBatch + 1 }, ErrInvalidClaim},
		{"missing worker", func(r *ClaimRequest) { r.WorkerID = "" }, ErrInvalidClaim},
		{"zero lease", func(r *ClaimRequest) { r.Lease = 0 }, ErrInvalidClaim},
		{"sub-millisecond lease", func(r *ClaimRequest) { r.Lease = 999 * time.Microsecond }, ErrInvalidClaim},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := valid
			tt.modify(&req)
			if _, err := (&Store{}).Claim(context.Background(), req); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Claim error = %v, want %v", err, tt.wantErr)
			}
		})
	}
	if err := valid.validate(); err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}
}

func TestCompleteRejectsInvalidResults(t *testing.T) {
	tests := map[string]json.RawMessage{
		"malformed":     json.RawMessage(`{"sum":`),
		"trailing data": json.RawMessage(`{} {}`),
		"oversized":     json.RawMessage(`"` + strings.Repeat("x", MaxResultBytes) + `"`),
	}
	for name, result := range tests {
		t.Run(name, func(t *testing.T) {
			err := (&Store{}).Complete(context.Background(), Lease{}, result)
			if !errors.Is(err, ErrInvalidResult) {
				t.Fatalf("Complete error = %v, want %v", err, ErrInvalidResult)
			}
		})
	}
}

func TestFailRejectsUnknownErrorClass(t *testing.T) {
	_, err := (&Store{}).Fail(context.Background(), Lease{}, Failure{Class: "transient"})
	if !errors.Is(err, jobs.ErrInvalidErrorClass) {
		t.Fatalf("Fail error = %v, want %v", err, jobs.ErrInvalidErrorClass)
	}
}

func TestNewValidatesArguments(t *testing.T) {
	if _, err := New(nil, jobs.DefaultBackoff()); err == nil {
		t.Fatal("New accepted a nil pool")
	}
}
