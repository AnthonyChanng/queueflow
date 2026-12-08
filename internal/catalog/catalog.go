// Package catalog lists the job kinds this deployment supports and checks each
// kind's payload shape. The API and the workers share it, so a job is accepted
// only if a worker can run it.
package catalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

// ErrUnknownKind identifies a kind with no registered handler.
var ErrUnknownKind = errors.New("unsupported job kind")

// Kind describes one supported job kind.
type Kind struct {
	Name string
	// Validate checks the payload's shape at submission time. A failure wraps
	// jobs.ErrInvalidPayload.
	Validate func(payload json.RawMessage) error
	// Handle runs one attempt.
	Handle jobs.Handler
}

// Catalog is an immutable set of kinds, safe for concurrent use.
type Catalog struct {
	kinds map[string]Kind
}

// New builds a catalog. It panics on a duplicate or incomplete kind, which is a
// programming error found at startup.
func New(kinds ...Kind) Catalog {
	c := Catalog{kinds: make(map[string]Kind, len(kinds))}
	for _, k := range kinds {
		if k.Name == "" || k.Validate == nil || k.Handle == nil {
			panic(fmt.Sprintf("catalog: kind %q is incomplete", k.Name))
		}
		if _, dup := c.kinds[k.Name]; dup {
			panic(fmt.Sprintf("catalog: kind %q registered twice", k.Name))
		}
		c.kinds[k.Name] = k
	}
	return c
}

// Default returns the kinds QueueFlow ships with.
func Default() Catalog {
	return New(NumbersAggregate, DemoFlaky, DemoSleep)
}

// Lookup returns the named kind.
func (c Catalog) Lookup(name string) (Kind, error) {
	k, ok := c.kinds[name]
	if !ok {
		return Kind{}, fmt.Errorf("%w: %q", ErrUnknownKind, name)
	}
	return k, nil
}

// Validate checks that kind is supported and that payload has its shape.
func (c Catalog) Validate(kind string, payload json.RawMessage) error {
	k, err := c.Lookup(kind)
	if err != nil {
		return err
	}
	return k.Validate(payload)
}

// Names lists the supported kinds in sorted order.
func (c Catalog) Names() []string {
	names := make([]string, 0, len(c.kinds))
	for name := range c.kinds {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// decodeStrict decodes exactly one JSON value into v, rejecting unknown fields,
// wrong types, and trailing data.
func decodeStrict(payload json.RawMessage, v any) error {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%w: %v", jobs.ErrInvalidPayload, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("%w: data after the JSON value", jobs.ErrInvalidPayload)
	}
	return nil
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{jobs.ErrInvalidPayload}, args...)...)
}
