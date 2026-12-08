// Package api is QueueFlow's HTTP interface for submitting and inspecting jobs.
// It only translates between HTTP and the store; the store owns every rule.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/anthonychanng/queueflow/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// MaxBodyBytes allows a 64 KiB payload plus room for the other fields.
	MaxBodyBytes = jobs.MaxPayloadBytes + 8<<10
	dbTimeout    = 5 * time.Second
	readyTimeout = 2 * time.Second
)

type server struct {
	store   *store.Store
	catalog catalog.Catalog
	ready   func(context.Context) error
	log     *slog.Logger
	metrics http.Handler // nil: no /metrics route
}

// Option configures the API handler.
type Option func(*server)

// WithMetrics serves h at GET /metrics. Like the rest of the API it has no
// authentication, so the listener must stay on a trusted interface.
func WithMetrics(h http.Handler) Option {
	return func(s *server) { s.metrics = h }
}

// New returns the API handler. ready reports whether the service can take
// traffic; PostgresReady is the usual choice.
func New(s *store.Store, c catalog.Catalog, ready func(context.Context) error, log *slog.Logger, opts ...Option) http.Handler {
	srv := &server{store: s, catalog: c, ready: ready, log: log}
	for _, opt := range opts {
		opt(srv)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", srv.submit)
	mux.HandleFunc("GET /v1/jobs/{id}", srv.getJob)
	mux.HandleFunc("GET /v1/jobs/{id}/attempts", srv.getAttempts)
	mux.HandleFunc("GET /healthz", srv.healthz)
	mux.HandleFunc("GET /readyz", srv.readyz)
	if srv.metrics != nil {
		mux.Handle("GET /metrics", srv.metrics)
	}
	return srv.logRequests(mux)
}

// PostgresReady reports ready when PostgreSQL answers and has every migration
// this binary needs.
func PostgresReady(pool *pgxpool.Pool) func(context.Context) error {
	return func(ctx context.Context) error {
		if err := pool.Ping(ctx); err != nil {
			return err
		}
		return migrations.CheckCurrent(ctx, pool)
	}
}

type apiError struct {
	status        int
	code, message string
}

type submitResponse struct {
	JobID  string      `json:"job_id"`
	Status jobs.Status `json:"status"`
}

func (s *server) submit(w http.ResponseWriter, r *http.Request) {
	if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mediaType != "application/json" {
		s.fail(w, r, &apiError{http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json"}, nil)
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) > 1 {
		s.fail(w, r, badRequest("invalid_header", "send at most one Idempotency-Key header"), nil)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		s.fail(w, r, &apiError{http.StatusRequestEntityTooLarge, "payload_too_large", "the request body exceeds 72 KiB"}, nil)
		return
	}
	if err != nil {
		s.fail(w, r, badRequest("invalid_body", "the request body could not be read"), nil)
		return
	}
	sub, apiErr := decodeSubmission(body)
	if apiErr != nil {
		s.fail(w, r, apiErr, nil)
		return
	}
	if len(keys) == 1 {
		if keys[0] == "" {
			s.fail(w, r, unprocessable("invalid_idempotency_key", "Idempotency-Key must be 1 to 128 bytes"), nil)
			return
		}
		sub.IdempotencyKey = keys[0]
	}
	// Generic limits first, so an oversized payload always gets 413, then the kind's
	// own payload shape. The store normalizes again; that is cheap and keeps the
	// store safe for callers that skip the API.
	normalized, err := sub.Normalize()
	if err != nil {
		s.fail(w, r, submissionError(err), nil)
		return
	}
	if err := s.catalog.Validate(sub.Kind, sub.Payload); err != nil {
		s.fail(w, r, submissionError(err), nil)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), dbTimeout)
	defer cancel()
	enqueued, err := s.store.Enqueue(ctx, sub)
	if err != nil {
		s.fail(w, r, submissionError(err), err)
		return
	}
	// The first line of a job's trail through the logs. The worker's lines carry
	// the same job_id.
	s.log.Info("job enqueued", "job_id", enqueued.JobID, "queue", normalized.Queue, "kind", normalized.Kind,
		"existing", enqueued.Existing)
	w.Header().Set("Location", "/v1/jobs/"+enqueued.JobID)
	if !enqueued.Existing {
		writeJSON(w, http.StatusAccepted, submitResponse{enqueued.JobID, jobs.StatusQueued})
		return
	}
	// A replay reports the job's current status, which may have moved on.
	job, err := s.store.GetJob(ctx, enqueued.JobID)
	if err != nil {
		s.fail(w, r, internalError(), err)
		return
	}
	writeJSON(w, http.StatusOK, submitResponse{job.ID, job.Status})
}

// submissionError maps validation and store errors to HTTP responses. Anything
// unrecognized is an internal error whose outcome the client cannot know.
func submissionError(err error) *apiError {
	switch {
	case errors.Is(err, store.ErrIdempotencyConflict):
		return &apiError{http.StatusConflict, "idempotency_conflict", "this Idempotency-Key was already used for a different request"}
	case errors.Is(err, jobs.ErrPayloadTooLarge):
		return &apiError{http.StatusRequestEntityTooLarge, "payload_too_large", "the payload exceeds 64 KiB"}
	case errors.Is(err, catalog.ErrUnknownKind):
		return unprocessable("unsupported_kind", err.Error())
	case errors.Is(err, jobs.ErrInvalidPayload):
		return unprocessable("invalid_payload", err.Error())
	case errors.Is(err, jobs.ErrInvalidQueue), errors.Is(err, jobs.ErrInvalidKind),
		errors.Is(err, jobs.ErrInvalidPriority), errors.Is(err, jobs.ErrInvalidRunAt),
		errors.Is(err, jobs.ErrInvalidMaxAttempts):
		return unprocessable("invalid_option", err.Error())
	case errors.Is(err, jobs.ErrInvalidIdempotencyKey):
		return unprocessable("invalid_idempotency_key", err.Error())
	default:
		return internalError()
	}
}

func internalError() *apiError {
	return &apiError{http.StatusInternalServerError, "internal_error",
		"the request failed; the job may or may not exist, so retry with the same Idempotency-Key"}
}

type jobResponse struct {
	JobID       string          `json:"job_id"`
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Status      jobs.Status     `json:"status"`
	Priority    int             `json:"priority"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	NextRunAt   time.Time       `json:"next_run_at"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	FinishedAt  *time.Time      `json:"finished_at,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	LastError   *string         `json:"last_error,omitempty"`
	RetryOf     *string         `json:"retry_of,omitempty"`
	RetriedAs   *string         `json:"retried_as,omitempty"`
}

func (s *server) getJob(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), dbTimeout)
	defer cancel()
	job, err := s.store.GetJob(ctx, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		s.fail(w, r, &apiError{http.StatusNotFound, "not_found", "no job has this ID"}, nil)
		return
	}
	if err != nil {
		s.fail(w, r, &apiError{http.StatusInternalServerError, "internal_error", "the job could not be read"}, err)
		return
	}
	writeJSON(w, http.StatusOK, jobResponse{
		JobID: job.ID, Queue: job.Queue, Kind: job.Kind, Status: job.Status, Priority: job.Priority,
		Attempts: job.Attempts, MaxAttempts: job.MaxAttempts, NextRunAt: job.NextRunAt.UTC(),
		CreatedAt: job.CreatedAt.UTC(), UpdatedAt: job.UpdatedAt.UTC(), FinishedAt: utc(job.FinishedAt),
		Result: job.Result, LastError: job.LastError, RetryOf: job.RetryOf, RetriedAs: job.RetriedAs,
	})
}

type attemptResponse struct {
	Attempt      int        `json:"attempt"`
	Status       string     `json:"status"`
	WorkerID     string     `json:"worker_id"`
	ErrorClass   *string    `json:"error_class,omitempty"`
	ErrorCode    *string    `json:"error_code,omitempty"`
	ErrorSummary *string    `json:"error_summary,omitempty"`
	StartedAt    time.Time  `json:"started_at"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
}

func (s *server) getAttempts(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), dbTimeout)
	defer cancel()
	id := r.PathValue("id")
	attempts, err := s.store.ListAttempts(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		s.fail(w, r, &apiError{http.StatusNotFound, "not_found", "no job has this ID"}, nil)
		return
	}
	if err != nil {
		s.fail(w, r, &apiError{http.StatusInternalServerError, "internal_error", "the attempts could not be read"}, err)
		return
	}
	out := make([]attemptResponse, len(attempts))
	for i, a := range attempts {
		out[i] = attemptResponse{
			Attempt: a.Number, Status: a.Status, WorkerID: a.WorkerID, ErrorClass: a.ErrorClass,
			ErrorCode: a.ErrorCode, ErrorSummary: a.ErrorSummary, StartedAt: a.StartedAt.UTC(),
			FinishedAt: utc(a.FinishedAt),
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"job_id": id, "attempts": out})
}

// healthz reports that the process is serving. It does not check PostgreSQL: a
// database outage should take the instance out of rotation, not restart it.
func (s *server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
	defer cancel()
	if err := s.ready(ctx); err != nil {
		s.log.Warn("not ready", "error", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// fail writes e as the JSON error body. A cause is logged, never sent to the client.
func (s *server) fail(w http.ResponseWriter, r *http.Request, e *apiError, cause error) {
	if cause != nil {
		s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "status", e.status, "error", cause)
	}
	writeJSON(w, e.status, map[string]any{"error": map[string]string{"code": e.code, "message": e.message}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // the status is already sent; a write error means the client left
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (s *server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.log.Info("request", "method", r.Method, "path", r.URL.Path, "status", rec.status,
			"duration_ms", time.Since(start).Milliseconds())
	})
}
