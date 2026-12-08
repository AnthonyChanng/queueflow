//go:build integration

package integration_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/api"
	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

type apiHarness struct {
	url   string
	pool  *pgxpool.Pool
	store *store.Store
}

func newAPI(t *testing.T, migrate bool) apiHarness {
	t.Helper()
	pool := newDatabase(t, migrate)
	s := newStore(t, pool, immediateRetry)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := httptest.NewServer(api.New(s, catalog.Default(), api.PostgresReady(pool), logger))
	t.Cleanup(server.Close)
	return apiHarness{url: server.URL, pool: pool, store: s}
}

type response struct {
	status int
	header http.Header
	body   map[string]any
}

func (h apiHarness) do(t *testing.T, method, path, body string, headers map[string]string) response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, h.url+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("%s %s: non-JSON response %d: %s", method, path, resp.StatusCode, raw)
	}
	return response{resp.StatusCode, resp.Header, decoded}
}

func (h apiHarness) submit(t *testing.T, body, key string) response {
	t.Helper()
	headers := map[string]string{}
	if key != "" {
		headers["Idempotency-Key"] = key
	}
	return h.do(t, http.MethodPost, "/v1/jobs", body, headers)
}

func errorCode(r response) string {
	e, _ := r.body["error"].(map[string]any)
	code, _ := e["code"].(string)
	return code
}

const aggregateBody = `{"kind":"numbers.aggregate","payload":{"numbers":[1,2,3]}}`

func TestSubmitAcceptsOnlyAfterCommit(t *testing.T) {
	h := newAPI(t, true)
	r := h.submit(t, aggregateBody, "")
	id, _ := r.body["job_id"].(string)
	if r.status != http.StatusAccepted || r.body["status"] != "queued" || r.header.Get("Location") != "/v1/jobs/"+id {
		t.Fatalf("POST = %d %v Location=%q", r.status, r.body, r.header.Get("Location"))
	}
	// The 202 was sent after the commit, so a separate connection sees the job.
	if got := loadJob(t, h.pool, id); got.status != "queued" {
		t.Fatalf("accepted job not visible: %+v", got)
	}

	// If the insert fails, the client gets 500 and no job exists.
	exec(t, h.pool, `CREATE FUNCTION reject_jobs() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected insert failure'; END $$`)
	exec(t, h.pool, `CREATE TRIGGER failpoint BEFORE INSERT ON jobs FOR EACH ROW EXECUTE FUNCTION reject_jobs()`)
	r = h.submit(t, aggregateBody, "fails")
	if r.status != http.StatusInternalServerError || errorCode(r) != "internal_error" {
		t.Fatalf("POST during a database failure = %d %v", r.status, r.body)
	}
	if msg, _ := r.body["error"].(map[string]any)["message"].(string); strings.Contains(msg, "injected") {
		t.Fatalf("the response leaked the database error: %q", msg)
	}
	exec(t, h.pool, "DROP TRIGGER failpoint ON jobs")
	if n := countJobs(t, h.pool); n != 1 {
		t.Fatalf("jobs after the failed submission = %d, want 1", n)
	}
	// The retry the 500 message asks for, with the same key, now succeeds.
	if r = h.submit(t, aggregateBody, "fails"); r.status != http.StatusAccepted {
		t.Fatalf("retry after the failure = %d %v", r.status, r.body)
	}
}

func TestSubmitRetryAfterLostResponse(t *testing.T) {
	h := newAPI(t, true)
	first := h.submit(t, aggregateBody, "order-7") // pretend this response never arrived
	if first.status != http.StatusAccepted {
		t.Fatalf("first POST = %d %v", first.status, first.body)
	}
	retry := h.submit(t, `{"payload": {"numbers": [1, 2, 3]}, "kind": "numbers.aggregate"}`, "order-7")
	if retry.status != http.StatusOK || retry.body["job_id"] != first.body["job_id"] || retry.body["status"] != "queued" {
		t.Fatalf("retry = %d %v, want 200 with job %v", retry.status, retry.body, first.body["job_id"])
	}
	conflict := h.submit(t, `{"kind":"numbers.aggregate","payload":{"numbers":[9]}}`, "order-7")
	if conflict.status != http.StatusConflict || errorCode(conflict) != "idempotency_conflict" {
		t.Fatalf("different body with the same key = %d %v", conflict.status, conflict.body)
	}
	if n := countJobs(t, h.pool); n != 1 {
		t.Fatalf("jobs = %d, want 1", n)
	}

	// A replay reports the job's current status.
	job := claimOne(t, h.store, jobs.DefaultQueue)
	if err := h.store.Complete(t.Context(), job.Lease, []byte(`{"sum":6}`)); err != nil {
		t.Fatal(err)
	}
	if late := h.submit(t, aggregateBody, "order-7"); late.status != http.StatusOK || late.body["status"] != "succeeded" {
		t.Fatalf("replay after completion = %d %v", late.status, late.body)
	}
}

func TestSubmitRejectsInvalidRequestsWithoutWriting(t *testing.T) {
	h := newAPI(t, true)
	bigPayload := `{"kind":"numbers.aggregate","payload":{"numbers":[1],"pad":"` + strings.Repeat("x", jobs.MaxPayloadBytes) + `"}}`
	tests := []struct {
		name, body, key, contentType string
		status                       int
		code                         string
	}{
		{"wrong content type", aggregateBody, "", "text/plain", 415, "unsupported_media_type"},
		{"body over 72 KiB", `{"kind":"numbers.aggregate","payload":"` + strings.Repeat("x", api.MaxBodyBytes) + `"}`, "", "", 413, "payload_too_large"},
		{"payload over 64 KiB", bigPayload, "", "", 413, "payload_too_large"},
		{"malformed JSON", `{"kind":`, "", "", 400, "invalid_json"},
		{"duplicate key", `{"kind":"numbers.aggregate","kind":"demo.sleep","payload":{"ms":1}}`, "", "", 400, "invalid_json"},
		{"unknown field", `{"type":"numbers.aggregate","kind":"numbers.aggregate","payload":{"numbers":[1]}}`, "", "", 400, "unknown_field"},
		{"null option", `{"kind":"numbers.aggregate","payload":{"numbers":[1]},"max_attempts":null}`, "", "", 400, "invalid_field"},
		{"unsupported kind", `{"kind":"email.send","payload":{}}`, "", "", 422, "unsupported_kind"},
		{"payload of the wrong shape", `{"kind":"numbers.aggregate","payload":{"numbers":"1,2"}}`, "", "", 422, "invalid_payload"},
		{"zero attempts", `{"kind":"numbers.aggregate","payload":{"numbers":[1]},"max_attempts":0}`, "", "", 422, "invalid_option"},
		{"priority out of range", `{"kind":"numbers.aggregate","payload":{"numbers":[1]},"priority":40000}`, "", "", 422, "invalid_option"},
		{"oversized key", aggregateBody, strings.Repeat("k", 129), "", 422, "invalid_idempotency_key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			headers := map[string]string{}
			if tt.key != "" {
				headers["Idempotency-Key"] = tt.key
			}
			if tt.contentType != "" {
				headers["Content-Type"] = tt.contentType
			}
			r := h.do(t, http.MethodPost, "/v1/jobs", tt.body, headers)
			if r.status != tt.status || errorCode(r) != tt.code {
				t.Fatalf("POST = %d %v, want %d %s", r.status, r.body, tt.status, tt.code)
			}
		})
	}
	t.Run("empty idempotency key", func(t *testing.T) {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, h.url+"/v1/jobs", bytes.NewBufferString(aggregateBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header["Idempotency-Key"] = []string{""}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnprocessableEntity {
			t.Fatalf("empty Idempotency-Key = %d, want 422", resp.StatusCode)
		}
	})
	if n := countJobs(t, h.pool); n != 0 {
		t.Fatalf("rejected requests wrote %d jobs", n)
	}
}

func TestGetJobAndAttempts(t *testing.T) {
	h := newAPI(t, true)
	id := h.submit(t, `{"kind":"demo.flaky","payload":{"fail_times":1},"max_attempts":3}`, "").body["job_id"].(string)

	fresh := h.do(t, http.MethodGet, "/v1/jobs/"+id+"/attempts", "", nil)
	if fresh.status != http.StatusOK || len(fresh.body["attempts"].([]any)) != 0 {
		t.Fatalf("attempts of a new job = %d %v", fresh.status, fresh.body)
	}

	first := claimOne(t, h.store, jobs.DefaultQueue)
	if _, err := h.store.Fail(t.Context(), first.Lease, store.Failure{Class: jobs.ErrorRetryable, Code: "flaky", Summary: "attempt 1 fails"}); err != nil {
		t.Fatal(err)
	}
	second := claimOne(t, h.store, jobs.DefaultQueue)
	if err := h.store.Complete(t.Context(), second.Lease, []byte(`{"attempt":2}`)); err != nil {
		t.Fatal(err)
	}

	job := h.do(t, http.MethodGet, "/v1/jobs/"+id, "", nil)
	b := job.body
	if job.status != http.StatusOK || b["status"] != "succeeded" || b["attempts"] != 2.0 || b["max_attempts"] != 3.0 ||
		b["kind"] != "demo.flaky" || b["queue"] != "default" || b["last_error"] != "attempt 1 fails" {
		t.Fatalf("GET job = %d %v", job.status, b)
	}
	if result, _ := json.Marshal(b["result"]); string(result) != `{"attempt":2}` {
		t.Fatalf("result = %s", result)
	}
	for _, field := range []string{"created_at", "updated_at", "next_run_at", "finished_at"} {
		text, _ := b[field].(string)
		ts, err := time.Parse(time.RFC3339Nano, text)
		if err != nil || ts.Location() != time.UTC || !strings.HasSuffix(text, "Z") {
			t.Fatalf("%s = %q is not a UTC RFC 3339 timestamp", field, text)
		}
	}
	for _, secret := range []string{"lease_token", "request_fingerprint", "payload"} {
		if _, ok := b[secret]; ok {
			t.Fatalf("GET job exposed %s", secret)
		}
	}

	attempts := h.do(t, http.MethodGet, "/v1/jobs/"+id+"/attempts", "", nil)
	list, _ := attempts.body["attempts"].([]any)
	if attempts.status != http.StatusOK || len(list) != 2 {
		t.Fatalf("GET attempts = %d %v", attempts.status, attempts.body)
	}
	a1, a2 := list[0].(map[string]any), list[1].(map[string]any)
	if a1["attempt"] != 1.0 || a1["status"] != "failed" || a1["error_class"] != "retryable" || a1["error_code"] != "flaky" ||
		a2["attempt"] != 2.0 || a2["status"] != "succeeded" || a2["worker_id"] != testWorker {
		t.Fatalf("attempts = %v", list)
	}
	if _, ok := a1["lease_token"]; ok {
		t.Fatal("attempts expose lease tokens")
	}

	for _, path := range []string{
		"/v1/jobs/00000000-0000-4000-8000-0000000000aa", "/v1/jobs/00000000-0000-4000-8000-0000000000aa/attempts",
		"/v1/jobs/not-a-uuid", "/v1/jobs/not-a-uuid/attempts",
	} {
		if r := h.do(t, http.MethodGet, path, "", nil); r.status != http.StatusNotFound || errorCode(r) != "not_found" {
			t.Fatalf("GET %s = %d %v, want 404", path, r.status, r.body)
		}
	}
}

func TestHealthAndReadiness(t *testing.T) {
	ready := newAPI(t, true)
	if r := ready.do(t, http.MethodGet, "/healthz", "", nil); r.status != http.StatusOK {
		t.Fatalf("healthz = %d", r.status)
	}
	if r := ready.do(t, http.MethodGet, "/readyz", "", nil); r.status != http.StatusOK || r.body["status"] != "ready" {
		t.Fatalf("readyz on a migrated database = %d %v", r.status, r.body)
	}

	// A database without the schema is reachable but not ready; the process is still healthy.
	unmigrated := newAPI(t, false)
	if r := unmigrated.do(t, http.MethodGet, "/readyz", "", nil); r.status != http.StatusServiceUnavailable {
		t.Fatalf("readyz without migrations = %d %v", r.status, r.body)
	}
	if r := unmigrated.do(t, http.MethodGet, "/healthz", "", nil); r.status != http.StatusOK {
		t.Fatalf("healthz without migrations = %d", r.status)
	}

	// An unreachable database is not ready either.
	ready.pool.Close()
	if r := ready.do(t, http.MethodGet, "/readyz", "", nil); r.status != http.StatusServiceUnavailable {
		t.Fatalf("readyz after closing the pool = %d %v", r.status, r.body)
	}
}
