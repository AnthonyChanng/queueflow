package api

import (
	"net/http"
	"testing"
	"time"
)

func TestDecodeSubmissionAcceptsAFullEnvelope(t *testing.T) {
	sub, err := decodeSubmission([]byte(`{"queue":"email","kind":"numbers.aggregate","payload":{"numbers":[1]},
		"priority":-3,"run_at":"2030-01-02T03:04:05.5+02:00","max_attempts":4}`))
	if err != nil {
		t.Fatalf("decodeSubmission: %+v", err)
	}
	wantRunAt := time.Date(2030, 1, 2, 1, 4, 5, 500_000_000, time.UTC)
	if sub.Queue != "email" || sub.Kind != "numbers.aggregate" || string(sub.Payload) != `{"numbers":[1]}` ||
		sub.Priority != -3 || !sub.RunAt.Equal(wantRunAt) || sub.MaxAttempts == nil || *sub.MaxAttempts != 4 {
		t.Fatalf("decoded %+v", sub)
	}
	minimal, err := decodeSubmission([]byte(`{"kind":"k","payload":[]}`))
	if err != nil || minimal.MaxAttempts != nil || !minimal.RunAt.IsZero() || minimal.Queue != "" {
		t.Fatalf("minimal envelope: %+v, %+v", minimal, err)
	}
}

func TestDecodeSubmissionRejectsBadShapes(t *testing.T) {
	tests := []struct {
		name, body string
		status     int
		code       string
	}{
		{"not JSON", `{"kind":`, http.StatusBadRequest, "invalid_json"},
		{"invalid UTF-8", "{\"kind\":\"\xff\"}", http.StatusBadRequest, "invalid_json"},
		{"trailing data", `{"kind":"k","payload":{}} {}`, http.StatusBadRequest, "invalid_json"},
		{"duplicate envelope key", `{"kind":"a","kind":"b","payload":{}}`, http.StatusBadRequest, "invalid_json"},
		{"duplicate payload key", `{"kind":"k","payload":{"a":1,"a":2}}`, http.StatusBadRequest, "invalid_json"},
		{"array body", `[]`, http.StatusBadRequest, "invalid_json"},
		{"null body", `null`, http.StatusBadRequest, "invalid_json"},
		{"unknown field", `{"kind":"k","payload":{},"type":"k"}`, http.StatusBadRequest, "unknown_field"},
		{"missing kind", `{"payload":{}}`, http.StatusBadRequest, "missing_field"},
		{"missing payload", `{"kind":"k"}`, http.StatusBadRequest, "missing_field"},
		{"null max_attempts", `{"kind":"k","payload":{},"max_attempts":null}`, http.StatusBadRequest, "invalid_field"},
		{"null payload", `{"kind":"k","payload":null}`, http.StatusBadRequest, "invalid_field"},
		{"string priority", `{"kind":"k","payload":{},"priority":"1"}`, http.StatusBadRequest, "invalid_field"},
		{"fractional attempts", `{"kind":"k","payload":{},"max_attempts":2.5}`, http.StatusBadRequest, "invalid_field"},
		{"numeric kind", `{"kind":7,"payload":{}}`, http.StatusBadRequest, "invalid_field"},
		{"run_at without zone", `{"kind":"k","payload":{},"run_at":"2030-01-02T03:04:05"}`, http.StatusBadRequest, "invalid_field"},
		{"empty queue", `{"kind":"k","payload":{},"queue":""}`, http.StatusUnprocessableEntity, "invalid_option"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeSubmission([]byte(tt.body))
			if err == nil || err.status != tt.status || err.code != tt.code {
				t.Fatalf("decodeSubmission(%s) = %+v, want %d %s", tt.body, err, tt.status, tt.code)
			}
		})
	}
}
