package api

import (
	"encoding/json"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

// envelopeFields lists the fields a submission may contain.
var envelopeFields = map[string]bool{
	"queue": true, "kind": true, "payload": true, "priority": true, "run_at": true, "max_attempts": true,
}

// decodeSubmission strictly decodes a POST /v1/jobs body. The shape is checked
// here: one JSON object, known fields, no duplicate keys, no nulls, correct
// types. That gives 400. Values such as an out-of-range priority are checked by
// jobs.Submission.Normalize and the catalog, and give 422.
func decodeSubmission(body []byte) (jobs.Submission, *apiError) {
	if !utf8.Valid(body) {
		return jobs.Submission{}, badRequest("invalid_json", "the request body is not valid UTF-8")
	}
	// Canonicalizing rejects invalid JSON, trailing data, and duplicate keys at any depth.
	if _, err := jobs.CanonicalJSON(body); err != nil {
		return jobs.Submission{}, badRequest("invalid_json", "the request body must be one JSON value with no duplicate keys")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return jobs.Submission{}, badRequest("invalid_json", "the request body must be a JSON object")
	}
	for name, raw := range fields {
		if !envelopeFields[name] {
			return jobs.Submission{}, badRequest("unknown_field", "unknown field "+quote(name))
		}
		// null is not the same as leaving a field out, so it is rejected, not defaulted.
		if string(raw) == "null" {
			return jobs.Submission{}, badRequest("invalid_field", quote(name)+" must not be null; omit it to use the default")
		}
	}
	for _, name := range []string{"kind", "payload"} {
		if _, ok := fields[name]; !ok {
			return jobs.Submission{}, badRequest("missing_field", quote(name)+" is required")
		}
	}

	var sub jobs.Submission
	sub.Payload = fields["payload"]
	if err := decodeField(fields, "kind", &sub.Kind); err != nil {
		return jobs.Submission{}, err
	}
	if err := decodeField(fields, "queue", &sub.Queue); err != nil {
		return jobs.Submission{}, err
	}
	if _, ok := fields["queue"]; ok && sub.Queue == "" {
		return jobs.Submission{}, unprocessable("invalid_option", `"queue" must not be empty`)
	}
	if err := decodeField(fields, "priority", &sub.Priority); err != nil {
		return jobs.Submission{}, err
	}
	if _, ok := fields["max_attempts"]; ok {
		var n int
		if err := decodeField(fields, "max_attempts", &n); err != nil {
			return jobs.Submission{}, err
		}
		sub.MaxAttempts = &n
	}
	if _, ok := fields["run_at"]; ok {
		var text string
		if err := decodeField(fields, "run_at", &text); err != nil {
			return jobs.Submission{}, err
		}
		runAt, err := time.Parse(time.RFC3339Nano, text)
		if err != nil {
			return jobs.Submission{}, badRequest("invalid_field", `"run_at" must be an RFC 3339 timestamp`)
		}
		sub.RunAt = runAt
	}
	return sub, nil
}

// decodeField decodes an optional field into v, leaving v unchanged if absent.
// Go's decoder rejects wrong types, fractions for integers, and out-of-range numbers.
func decodeField(fields map[string]json.RawMessage, name string, v any) *apiError {
	raw, ok := fields[name]
	if !ok {
		return nil
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return badRequest("invalid_field", quote(name)+" has the wrong type")
	}
	return nil
}

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func badRequest(code, message string) *apiError {
	return &apiError{status: http.StatusBadRequest, code: code, message: message}
}

func unprocessable(code, message string) *apiError {
	return &apiError{status: http.StatusUnprocessableEntity, code: code, message: message}
}
