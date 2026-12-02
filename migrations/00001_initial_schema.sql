-- +goose Up
CREATE TABLE jobs (
    id UUID PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind <> ''),
    -- JSON retains the submitted numeric spelling; JSONB can normalize it.
    payload JSON NOT NULL CHECK (octet_length(payload::text) <= 65536),
    status TEXT NOT NULL DEFAULT 'queued'
        CONSTRAINT jobs_status_check CHECK (status IN ('queued', 'running', 'succeeded', 'dead')),
    attempts SMALLINT NOT NULL DEFAULT 0,
    max_attempts SMALLINT NOT NULL DEFAULT 3,
    scheduling_generation BIGINT NOT NULL DEFAULT 1 CHECK (scheduling_generation > 0),
    next_run_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    lease_token UUID,
    lease_expires_at TIMESTAMPTZ,
    result JSON CHECK (octet_length(result::text) <= 65536),
    last_error TEXT CHECK (octet_length(last_error) <= 4096),
    idempotency_key TEXT COLLATE "C" UNIQUE
        CHECK (octet_length(idempotency_key) BETWEEN 1 AND 128),
    request_fingerprint BYTEA NOT NULL CHECK (octet_length(request_fingerprint) = 32),
    fingerprint_version SMALLINT NOT NULL CHECK (fingerprint_version > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    CONSTRAINT jobs_max_attempts_check CHECK (max_attempts BETWEEN 1 AND 10),
    CONSTRAINT jobs_attempts_check CHECK (attempts BETWEEN 0 AND max_attempts),
    CONSTRAINT jobs_started_check CHECK (status = 'queued' OR attempts > 0),
    CONSTRAINT jobs_lease_check CHECK (
        (status = 'running' AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
        OR (status <> 'running' AND lease_token IS NULL AND lease_expires_at IS NULL)
    ),
    CONSTRAINT jobs_finished_check CHECK (
        (status IN ('succeeded', 'dead')) = (finished_at IS NOT NULL)
    ),
    CONSTRAINT jobs_result_status_check CHECK (result IS NULL OR status = 'succeeded')
);

CREATE TABLE job_attempts (
    job_id UUID NOT NULL REFERENCES jobs (id),
    attempt_number SMALLINT NOT NULL CHECK (attempt_number BETWEEN 1 AND 10),
    scheduling_generation BIGINT NOT NULL CHECK (scheduling_generation > 0),
    lease_token UUID NOT NULL,
    worker_id TEXT NOT NULL CHECK (worker_id <> ''),
    status TEXT NOT NULL
        CONSTRAINT job_attempts_status_check CHECK (
            status IN ('running', 'succeeded', 'failed', 'timed_out', 'lease_expired')
        ),
    error_class TEXT CHECK (error_class IN ('retryable', 'permanent')),
    error_code TEXT,
    error_summary TEXT CHECK (octet_length(error_summary) <= 4096),
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    PRIMARY KEY (job_id, attempt_number),
    CONSTRAINT job_attempts_finished_check CHECK (
        (status <> 'running') = (finished_at IS NOT NULL)
    ),
    CONSTRAINT job_attempts_error_class_state_check CHECK (
        (status IN ('running', 'succeeded') AND error_class IS NULL)
        OR (status IN ('failed', 'timed_out', 'lease_expired') AND error_class IS NOT NULL)
    )
);

CREATE TABLE outbox (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES jobs (id),
    scheduling_generation BIGINT NOT NULL CHECK (scheduling_generation > 0),
    available_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (job_id, scheduling_generation)
);

-- These indexes contain only the rows needed by each future background scan.
CREATE INDEX jobs_queued_due_idx ON jobs (next_run_at, id) WHERE status = 'queued';
CREATE INDEX jobs_running_lease_idx ON jobs (lease_expires_at, id) WHERE status = 'running';
CREATE INDEX outbox_unpublished_due_idx ON outbox (available_at, id) WHERE published_at IS NULL;
