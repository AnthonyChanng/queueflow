-- +goose Up
-- QueueFlow is PostgreSQL-only from M07: workers claim from jobs directly, so the
-- outbox written for a Redis dispatcher has no reader. No table references it.
DROP TABLE outbox;

-- Every row that satisfied migration 00001 satisfies these constraints too: each
-- one only widens the old rule to allow the new cancelled state.
ALTER TABLE jobs
    ADD COLUMN queue TEXT COLLATE "C" NOT NULL DEFAULT 'default'
        CONSTRAINT jobs_queue_check CHECK (octet_length(queue) BETWEEN 1 AND 128),
    ADD COLUMN priority SMALLINT NOT NULL DEFAULT 0,
    DROP CONSTRAINT jobs_status_check,
    ADD CONSTRAINT jobs_status_check
        CHECK (status IN ('queued', 'running', 'succeeded', 'dead', 'cancelled')),
    -- A job cancelled while it waited to retry already has attempts.
    DROP CONSTRAINT jobs_started_check,
    ADD CONSTRAINT jobs_started_check CHECK (status IN ('queued', 'cancelled') OR attempts > 0),
    DROP CONSTRAINT jobs_finished_check,
    ADD CONSTRAINT jobs_finished_check CHECK (
        (status IN ('succeeded', 'dead', 'cancelled')) = (finished_at IS NOT NULL)
    );

-- The claim query filters on queue and status and orders by priority DESC,
-- next_run_at, id. This index matches that order, so a claim reads the first
-- due rows of one queue instead of sorting every queued job.
DROP INDEX jobs_queued_due_idx;
CREATE INDEX jobs_claim_idx ON jobs (queue, priority DESC, next_run_at, id)
    WHERE status = 'queued';

-- CHECK constraints see one row version, so they cannot compare a row's old and new
-- status. These triggers do. They run AFTER the row is written, so NOT NULL and
-- CHECK errors come first and no other trigger can change the value afterwards.
-- Violations use SQLSTATE 23514 (check_violation) with a constraint name, like a
-- CHECK constraint, so callers can tell them apart.
-- +goose StatementBegin
CREATE FUNCTION jobs_enforce_transition() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> 'queued' THEN
            RAISE EXCEPTION 'a new job must be queued, not %', NEW.status
                USING ERRCODE = 'check_violation', CONSTRAINT = 'jobs_status_transition';
        END IF;
    ELSIF (OLD.status, NEW.status) NOT IN (
        ('queued', 'running'),
        ('queued', 'cancelled'),
        ('running', 'succeeded'),
        ('running', 'queued'),
        ('running', 'dead')
    ) THEN
        RAISE EXCEPTION 'job status cannot change from % to %', OLD.status, NEW.status
            USING ERRCODE = 'check_violation', CONSTRAINT = 'jobs_status_transition';
    END IF;
    RETURN NULL; -- ignored for AFTER triggers
END;
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION job_attempts_enforce_transition() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> 'running' THEN
            RAISE EXCEPTION 'a new attempt must be running, not %', NEW.status
                USING ERRCODE = 'check_violation', CONSTRAINT = 'job_attempts_status_transition';
        END IF;
    ELSIF OLD.status <> 'running' THEN
        RAISE EXCEPTION 'a finished attempt cannot change from % to %', OLD.status, NEW.status
            USING ERRCODE = 'check_violation', CONSTRAINT = 'job_attempts_status_transition';
    END IF;
    RETURN NULL; -- ignored for AFTER triggers
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER jobs_status_insert AFTER INSERT ON jobs
    FOR EACH ROW EXECUTE FUNCTION jobs_enforce_transition();
-- The WHEN clause skips updates that keep the status, such as lease renewals.
CREATE TRIGGER jobs_status_update AFTER UPDATE ON jobs
    FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status)
    EXECUTE FUNCTION jobs_enforce_transition();

CREATE TRIGGER job_attempts_status_insert AFTER INSERT ON job_attempts
    FOR EACH ROW EXECUTE FUNCTION job_attempts_enforce_transition();
CREATE TRIGGER job_attempts_status_update AFTER UPDATE ON job_attempts
    FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status)
    EXECUTE FUNCTION job_attempts_enforce_transition();
