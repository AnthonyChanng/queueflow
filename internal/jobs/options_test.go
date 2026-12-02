package jobs_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

func TestResolveMaxAttempts(t *testing.T) {
	tests := []struct {
		name    string
		omitted bool
		input   int
		want    int
		wantErr error
	}{
		{name: "omitted defaults to three", omitted: true, want: 3},
		{name: "one means no retries", input: 1, want: 1},
		{name: "explicit default", input: 3, want: 3},
		{name: "custom limit", input: 5, want: 5},
		{name: "upper bound", input: 10, want: 10},
		{name: "explicit zero is not omission", input: 0, wantErr: jobs.ErrInvalidMaxAttempts},
		{name: "negative", input: -1, wantErr: jobs.ErrInvalidMaxAttempts},
		{name: "above upper bound", input: 11, wantErr: jobs.ErrInvalidMaxAttempts},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var requested *int
			if !tt.omitted {
				requested = &tt.input
			}

			got, err := jobs.ResolveMaxAttempts(requested)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ResolveMaxAttempts() error = %v, want %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("ResolveMaxAttempts() = %d, want %d", got, tt.want)
			}
		})
	}
}

func ExampleResolveMaxAttempts() {
	limit, err := jobs.ResolveMaxAttempts(nil)
	fmt.Println(limit, err)

	requested := 5
	limit, err = jobs.ResolveMaxAttempts(&requested)
	fmt.Println(limit, err)

	zero := 0
	_, err = jobs.ResolveMaxAttempts(&zero)
	fmt.Println(errors.Is(err, jobs.ErrInvalidMaxAttempts))

	// Output:
	// 3 <nil>
	// 5 <nil>
	// true
}
