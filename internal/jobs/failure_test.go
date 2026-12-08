package jobs_test

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

func TestErrorClassValidate(t *testing.T) {
	tests := []struct {
		class   jobs.ErrorClass
		wantErr error
	}{
		{class: "retryable"},
		{class: "permanent"},
		{class: "", wantErr: jobs.ErrInvalidErrorClass},
		{class: "transient", wantErr: jobs.ErrInvalidErrorClass},
		{class: "Retryable", wantErr: jobs.ErrInvalidErrorClass},
	}
	for _, tt := range tests {
		if err := tt.class.Validate(); !errors.Is(err, tt.wantErr) {
			t.Errorf("ErrorClass(%q).Validate() error = %v, want %v", tt.class, err, tt.wantErr)
		}
	}
}

func TestCleanErrorText(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		maxBytes int
		want     string
	}{
		{name: "short text is unchanged", input: "timeout", maxBytes: 10, want: "timeout"},
		{name: "exact limit is unchanged", input: "abcd", maxBytes: 4, want: "abcd"},
		{name: "ASCII is cut at the limit", input: "abcdef", maxBytes: 4, want: "abcd"},
		// "é" is two bytes; cutting at 3 would split the second one.
		{name: "multi-byte character is not split", input: "éé", maxBytes: 3, want: "é"},
		{name: "four-byte character is dropped whole", input: "a😀", maxBytes: 4, want: "a"},
		{name: "NUL bytes are removed", input: "a\x00b", maxBytes: 10, want: "ab"},
		{name: "invalid UTF-8 is replaced", input: "a\xffb", maxBytes: 10, want: "a�b"},
		{name: "empty stays empty", input: "", maxBytes: 10, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := jobs.CleanErrorText(tt.input, tt.maxBytes); got != tt.want {
				t.Fatalf("CleanErrorText(%q, %d) = %q, want %q", tt.input, tt.maxBytes, got, tt.want)
			}
		})
	}

	long := strings.Repeat("é", jobs.MaxErrorSummaryBytes) // twice the limit in bytes
	got := jobs.CleanErrorText(long, jobs.MaxErrorSummaryBytes)
	if len(got) != jobs.MaxErrorSummaryBytes || !utf8.ValidString(got) {
		t.Fatalf("long summary: %d bytes, valid UTF-8 = %v", len(got), utf8.ValidString(got))
	}
}
