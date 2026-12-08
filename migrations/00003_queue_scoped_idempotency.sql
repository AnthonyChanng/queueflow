-- +goose Up
-- M08: an idempotency key is unique within its queue, not across the deployment.
-- Two producers that use different queues can pick keys without coordinating. The
-- request fingerprint still turns a reused key with different content into a
-- conflict, instead of silently returning the other job.
-- Every row that satisfied the old deployment-wide constraint satisfies this one.
ALTER TABLE jobs DROP CONSTRAINT jobs_idempotency_key_key;
CREATE UNIQUE INDEX jobs_queue_idempotency_key_idx ON jobs (queue, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- Bound the handler name like the queue name. Go validates both before insert.
ALTER TABLE jobs ADD CONSTRAINT jobs_kind_length_check CHECK (octet_length(kind) <= 128);
