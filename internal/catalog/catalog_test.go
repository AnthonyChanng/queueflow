package catalog_test

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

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
