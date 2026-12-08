-- +goose Up
-- M11: an operator can run a dead or cancelled job again. The retry is a new job
-- that copies the old one, so a finished job stays final and keeps its attempt
-- history. This column links the copy to its source.
--
-- A nullable column with no default does not rewrite the table. If a later
-- retention job deletes the source, the copy stays and loses only the link.
ALTER TABLE jobs
    ADD COLUMN retry_of UUID REFERENCES jobs (id) ON DELETE SET NULL
        CONSTRAINT jobs_retry_of_check CHECK (retry_of <> id);

-- A job has at most one retry, so asking twice returns the same new job. The
-- index is partial: only retries have an entry. It also serves the lookup from a
-- job to its retry.
CREATE UNIQUE INDEX jobs_retry_of_idx ON jobs (retry_of) WHERE retry_of IS NOT NULL;
