package jobs_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

func TestCanonicalJSON(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "keys are sorted", input: `{"b":1,"a":2}`, want: `{"a":2,"b":1}`},
		{name: "nested keys are sorted", input: `{"z":{"y":1,"x":[{"d":1,"c":2}]}}`, want: `{"z":{"x":[{"c":2,"d":1}],"y":1}}`},
		{name: "whitespace is removed", input: " { \"a\" : [ 1 , 2 ] }\n", want: `{"a":[1,2]}`},
		{name: "array order is kept", input: `[3,1,2]`, want: `[3,1,2]`},
		{name: "number spelling is kept", input: `[1,1.0,1e2,-0,9007199254740993]`, want: `[1,1.0,1e2,-0,9007199254740993]`},
		{name: "string escapes are normalized", input: `"A\/b"`, want: `"A/b"`},
		{name: "keys sort by bytes", input: `{"é":1,"z":2,"Z":3}`, want: `{"Z":3,"z":2,"é":1}`},
		{name: "scalars", input: `[true,false,null,"x"]`, want: `[true,false,null,"x"]`},
		{name: "empty containers", input: `{"a":{},"b":[]}`, want: `{"a":{},"b":[]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := jobs.CanonicalJSON([]byte(tt.input))
			if err != nil || string(got) != tt.want {
				t.Fatalf("CanonicalJSON(%s) = %s, %v; want %s", tt.input, got, err, tt.want)
			}
		})
	}
}

func TestCanonicalJSONRejectsAmbiguousInput(t *testing.T) {
	for name, input := range map[string]string{
		"duplicate key":        `{"a":1,"a":2}`,
		"nested duplicate key": `{"x":{"a":1,"a":1}}`,
		"trailing value":       `{} {}`,
		"trailing garbage":     `[1] x`,
		"truncated":            `{"a":`,
		"bare word":            `hello`,
		"leading zero":         `01`,
		"empty":                ``,
		"single quotes":        `{'a':1}`,
		"missing colon":        `{"a" 1}`,
		"trailing comma":       `[1,]`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := jobs.CanonicalJSON([]byte(input)); !errors.Is(err, jobs.ErrInvalidPayload) {
				t.Fatalf("CanonicalJSON(%q) error = %v, want %v", input, err, jobs.ErrInvalidPayload)
			}
		})
	}
	deep := strings.Repeat("[", 20000) + strings.Repeat("]", 20000)
	if _, err := jobs.CanonicalJSON([]byte(deep)); !errors.Is(err, jobs.ErrInvalidPayload) {
		t.Fatalf("20,000 levels of nesting: error = %v, want %v", err, jobs.ErrInvalidPayload)
	}
}
