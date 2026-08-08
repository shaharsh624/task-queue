-- Phase 2: a log of every completion, purely for testing concurrency
-- safety. This is NOT part of the core state machine — production code
-- doesn't need this table. It exists so a stress test can ask: "did any
-- job_id get completed by more than one worker?" If SKIP LOCKED is
-- working correctly, the answer will always be no.

CREATE TABLE processed_by_log (
    id           BIGSERIAL PRIMARY KEY,
    job_id       UUID NOT NULL,
    worker_id    TEXT NOT NULL,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_processed_by_log_job_id ON processed_by_log (job_id);
