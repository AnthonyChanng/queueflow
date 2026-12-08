package jobs_test

import (
	"errors"
	"testing"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

func TestStatusValidate(t *testing.T) {
	tests := []struct {
		name    string
		status  jobs.Status
		wantErr error
	}{
		{name: "queued", status: "queued"},
		{name: "running", status: "running"},
		{name: "succeeded", status: "succeeded"},
		{name: "dead", status: "dead"},
		{name: "cancelled", status: "cancelled"},
		{name: "zero value", status: "", wantErr: jobs.ErrInvalidStatus},
		{name: "unknown", status: "completed", wantErr: jobs.ErrInvalidStatus},
		{name: "retry is queued", status: "retry", wantErr: jobs.ErrInvalidStatus},
		{name: "case matters", status: "QUEUED", wantErr: jobs.ErrInvalidStatus},
		{name: "whitespace is invalid", status: " queued ", wantErr: jobs.ErrInvalidStatus},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.status.Validate(); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Status(%q).Validate() error = %v, want %v", tt.status, err, tt.wantErr)
			}
		})
	}
}
