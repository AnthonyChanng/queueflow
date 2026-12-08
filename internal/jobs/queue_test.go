package jobs_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

func TestValidateQueue(t *testing.T) {
	tests := []struct {
		name    string
		queue   string
		wantErr error
	}{
		{name: "default", queue: jobs.DefaultQueue},
		{name: "one byte", queue: "a"},
		{name: "at the byte limit", queue: strings.Repeat("q", 128)},
		{name: "multi-byte counts bytes", queue: strings.Repeat("é", 64)},
		{name: "empty", queue: "", wantErr: jobs.ErrInvalidQueue},
		{name: "over the byte limit", queue: strings.Repeat("q", 129), wantErr: jobs.ErrInvalidQueue},
		{name: "multi-byte over the limit", queue: strings.Repeat("é", 65), wantErr: jobs.ErrInvalidQueue},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := jobs.ValidateQueue(tt.queue); !errors.Is(err, tt.wantErr) {
				t.Fatalf("ValidateQueue(%q) error = %v, want %v", tt.queue, err, tt.wantErr)
			}
		})
	}
}
