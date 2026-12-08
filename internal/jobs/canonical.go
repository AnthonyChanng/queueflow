package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
)

// ErrInvalidPayload identifies a payload that is not exactly one valid JSON value
// or that repeats an object key.
var ErrInvalidPayload = errors.New("invalid payload")

// CanonicalJSON re-encodes one JSON value so that equal content gives equal bytes:
// object keys are sorted byte-wise, insignificant whitespace is dropped, and
// strings are re-escaped one consistent way. Array order is kept, and so is each
// number exactly as written, with no float conversion. 1 and 1.0 therefore stay
// different, and so do 1e2 and 100.
//
// It rejects invalid JSON, trailing data, and duplicate object keys. Parsers
// disagree about which duplicate wins, so such a payload has no single meaning.
// The caller must check UTF-8 validity: the decoder silently replaces bad bytes.
func CanonicalJSON(data []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var out bytes.Buffer
	if err := canonicalValue(dec, &out); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: data after the JSON value", ErrInvalidPayload)
	}
	return out.Bytes(), nil
}

func canonicalValue(dec *json.Decoder, out *bytes.Buffer) error {
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	switch v := tok.(type) {
	case json.Delim:
		if v == '{' {
			return canonicalObject(dec, out)
		}
		return canonicalArray(dec, out) // Token only returns '{' or '[' here
	case string:
		writeJSONString(out, v)
	case json.Number:
		out.WriteString(v.String())
	case bool:
		out.WriteString(strconv.FormatBool(v))
	case nil:
		out.WriteString("null")
	}
	return nil
}

func canonicalObject(dec *json.Decoder, out *bytes.Buffer) error {
	type member struct {
		key   string
		value []byte
	}
	var members []member
	seen := make(map[string]bool)
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidPayload, err)
		}
		key := tok.(string) // inside an object, the decoder only yields string keys here
		if seen[key] {
			return fmt.Errorf("%w: duplicate object key %q", ErrInvalidPayload, key)
		}
		seen[key] = true
		var value bytes.Buffer
		if err := canonicalValue(dec, &value); err != nil {
			return err
		}
		members = append(members, member{key, value.Bytes()})
	}
	if _, err := dec.Token(); err != nil { // the closing '}'
		return fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	slices.SortFunc(members, func(a, b member) int { return strings.Compare(a.key, b.key) })
	out.WriteByte('{')
	for i, m := range members {
		if i > 0 {
			out.WriteByte(',')
		}
		writeJSONString(out, m.key)
		out.WriteByte(':')
		out.Write(m.value)
	}
	out.WriteByte('}')
	return nil
}

func canonicalArray(dec *json.Decoder, out *bytes.Buffer) error {
	out.WriteByte('[')
	for i := 0; dec.More(); i++ {
		if i > 0 {
			out.WriteByte(',')
		}
		if err := canonicalValue(dec, out); err != nil {
			return err
		}
	}
	if _, err := dec.Token(); err != nil { // the closing ']'
		return fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	out.WriteByte(']')
	return nil
}

func writeJSONString(out *bytes.Buffer, s string) {
	encoded, _ := json.Marshal(s) // a string always marshals; its escaping is deterministic
	out.Write(encoded)
}
