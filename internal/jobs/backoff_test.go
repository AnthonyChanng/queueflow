package jobs_test

import (
	"errors"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

func TestBackoffValidate(t *testing.T) {
	tests := []struct {
		name      string
		base, cap time.Duration
		wantErr   error
	}{
		{name: "defaults", base: time.Second, cap: 10 * time.Minute},
		{name: "base equals cap", base: time.Second, cap: time.Second},
		{name: "zero base", base: 0, cap: time.Second, wantErr: jobs.ErrInvalidBackoff},
		{name: "negative base", base: -time.Second, cap: time.Second, wantErr: jobs.ErrInvalidBackoff},
		{name: "cap below base", base: time.Minute, cap: time.Second, wantErr: jobs.ErrInvalidBackoff},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := jobs.Backoff{Base: tt.base, Cap: tt.cap}.Validate()
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Validate() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
	if err := jobs.DefaultBackoff().Validate(); err != nil {
		t.Fatalf("default backoff is invalid: %v", err)
	}
}

func TestBackoffDelay(t *testing.T) {
	base, limit := time.Second, 10*time.Minute
	tests := []struct {
		name     string
		attempts int
		random   float64
		want     time.Duration
	}{
		{name: "no jitter draw gives zero", attempts: 1, random: 0, want: 0},
		{name: "first retry ceiling is two seconds", attempts: 1, random: 0.5, want: time.Second},
		{name: "ceiling doubles per attempt", attempts: 3, random: 0.5, want: 4 * time.Second},
		{name: "zero attempts uses the base", attempts: 0, random: 0.25, want: 250 * time.Millisecond},
		{name: "cap applies before jitter", attempts: 10, random: 0.5, want: 5 * time.Minute},
		{name: "huge attempt counts stay capped", attempts: 1_000_000, random: 0.5, want: 5 * time.Minute},
		{name: "draw just below one stays within the ceiling", attempts: 2, random: 0.999, want: 3996 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := jobs.Backoff{Base: base, Cap: limit, Random: func() float64 { return tt.random }}
			if got := b.Delay(tt.attempts); got != tt.want {
				t.Fatalf("Delay(%d) with draw %v = %s, want %s", tt.attempts, tt.random, got, tt.want)
			}
		})
	}
}

func TestBackoffCeiling(t *testing.T) {
	b := jobs.Backoff{Base: 3 * time.Second, Cap: 20 * time.Second}
	// 3, 6, 12, then 24 is over the cap of 20.
	for attempts, want := range []time.Duration{3 * time.Second, 6 * time.Second, 12 * time.Second, 20 * time.Second, 20 * time.Second} {
		if got := b.Ceiling(attempts); got != want {
			t.Errorf("Ceiling(%d) = %s, want %s", attempts, got, want)
		}
	}
	huge := jobs.Backoff{Base: time.Duration(1 << 61), Cap: time.Duration(1<<63 - 1)}
	if got := huge.Ceiling(5); got != huge.Cap {
		t.Errorf("Ceiling near the int64 limit = %d, want the cap %d", got, huge.Cap)
	}
}

func TestBackoffDefaultRandomStaysInBounds(t *testing.T) {
	b := jobs.DefaultBackoff()
	for attempts := range 12 {
		ceiling := b.Ceiling(attempts)
		for range 1000 {
			if d := b.Delay(attempts); d < 0 || d > ceiling {
				t.Fatalf("Delay(%d) = %s, outside [0, %s]", attempts, d, ceiling)
			}
		}
	}
}
