package catalog_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
)

func TestDefaultCatalogValidatesPayloads(t *testing.T) {
	c := catalog.Default()
	if got := c.Names(); !slices.Equal(got, []string{"demo.flaky", "demo.sleep", "numbers.aggregate"}) {
		t.Fatalf("Names() = %v", got)
	}
	tooMany := `{"numbers":[` + strings.TrimSuffix(strings.Repeat("1,", catalog.MaxAggregateNumbers+1), ",") + `]}`
	tests := []struct {
		kind, payload string
		wantErr       error
	}{
		{"numbers.aggregate", `{"numbers":[1,2,3]}`, nil},
		{"numbers.aggregate", `{"numbers":[-9223372036854775808,9223372036854775807]}`, nil},
		{"numbers.aggregate", `{"numbers":[]}`, jobs.ErrInvalidPayload},
		{"numbers.aggregate", `{}`, jobs.ErrInvalidPayload},
		{"numbers.aggregate", `null`, jobs.ErrInvalidPayload},
		{"numbers.aggregate", `{"numbers":[1.5]}`, jobs.ErrInvalidPayload},
		{"numbers.aggregate", `{"numbers":[9223372036854775808]}`, jobs.ErrInvalidPayload},
		{"numbers.aggregate", `{"numbers":"1,2"}`, jobs.ErrInvalidPayload},
		{"numbers.aggregate", `{"numbers":[1],"extra":true}`, jobs.ErrInvalidPayload},
		{"numbers.aggregate", `[1,2,3]`, jobs.ErrInvalidPayload},
		{"numbers.aggregate", tooMany, jobs.ErrInvalidPayload},
		{"demo.flaky", `{"fail_times":0}`, nil},
		{"demo.flaky", `{"fail_times":10}`, nil},
		{"demo.flaky", `{"fail_times":11}`, jobs.ErrInvalidPayload},
		{"demo.flaky", `{"fail_times":-1}`, jobs.ErrInvalidPayload},
		{"demo.flaky", `{}`, jobs.ErrInvalidPayload},
		{"demo.sleep", `{"ms":0}`, nil},
		{"demo.sleep", `{"ms":60000}`, nil},
		{"demo.sleep", `{"ms":60001}`, jobs.ErrInvalidPayload},
		{"demo.sleep", `{"ms":"5"}`, jobs.ErrInvalidPayload},
		{"email.send", `{}`, catalog.ErrUnknownKind},
		{"", `{}`, catalog.ErrUnknownKind},
	}
	for _, tt := range tests {
		if err := c.Validate(tt.kind, json.RawMessage(tt.payload)); !errors.Is(err, tt.wantErr) {
			name := tt.payload
			if len(name) > 40 {
				name = name[:40] + "..."
			}
			t.Errorf("Validate(%s, %s) error = %v, want %v", tt.kind, name, err, tt.wantErr)
		}
	}
}

func TestNewRejectsDuplicateKinds(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("New accepted a duplicate kind")
		}
	}()
	catalog.New(catalog.DemoSleep, catalog.DemoSleep)
}

func TestBuiltInHandlers(t *testing.T) {
	c := catalog.Default()
	run := func(kind, payload string, attempt int) (string, error) {
		t.Helper()
		k, err := c.Lookup(kind)
		if err != nil {
			t.Fatal(err)
		}
		out, err := k.Handle(t.Context(), jobs.Job{Kind: kind, Payload: json.RawMessage(payload), Attempt: attempt, MaxAttempts: 3})
		return string(out), err
	}
	if out, err := run("numbers.aggregate", `{"numbers":[4,-2,9]}`, 1); err != nil || out != `{"count":3,"sum":11,"min":-2,"max":9}` {
		t.Errorf("aggregate = %s, %v", out, err)
	}
	if _, err := run("numbers.aggregate", `{"numbers":[9223372036854775807,1]}`, 1); !jobs.IsPermanent(err) {
		t.Errorf("overflow error = %v, want a permanent error", err)
	}
	if _, err := run("numbers.aggregate", `{"numbers":[-9223372036854775808,-1]}`, 1); !jobs.IsPermanent(err) {
		t.Errorf("negative overflow error = %v, want a permanent error", err)
	}
	if _, err := run("numbers.aggregate", `{"numbers":[]}`, 1); !jobs.IsPermanent(err) {
		t.Errorf("invalid payload error = %v, want a permanent error", err)
	}
	if _, err := run("demo.flaky", `{"fail_times":2}`, 2); err == nil || jobs.IsPermanent(err) {
		t.Errorf("flaky attempt 2 of 2 failures: error = %v, want a retryable error", err)
	}
	if out, err := run("demo.flaky", `{"fail_times":2}`, 3); err != nil || out != `{"attempt":3}` {
		t.Errorf("flaky attempt 3 = %s, %v", out, err)
	}
	if out, err := run("demo.sleep", `{"ms":1}`, 1); err != nil || out != `{"slept_ms":1}` {
		t.Errorf("sleep = %s, %v", out, err)
	}

	sleep, _ := c.Lookup("demo.sleep")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	start := time.Now()
	if _, err := sleep.Handle(ctx, jobs.Job{Payload: json.RawMessage(`{"ms":60000}`)}); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled sleep error = %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("cancelled sleep took %s", elapsed)
	}
}

func TestPermanentWrapping(t *testing.T) {
	base := errors.New("bad input")
	wrapped := fmt.Errorf("handler: %w", jobs.Permanent(base))
	if !jobs.IsPermanent(wrapped) || !errors.Is(wrapped, base) || jobs.IsPermanent(base) || jobs.Permanent(nil) != nil {
		t.Fatal("Permanent must survive wrapping, keep the cause, and leave nil alone")
	}
}
