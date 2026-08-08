-- Phase 1: core jobs table.
-- No history/audit table yet (that's Phase 7 / NFR6.1) — keeping the
-- surface area small so the state machine is easy to reason about first.

CREATE EXTENSION IF NOT EXISTS pgcrypto; -- gives us gen_random_uuid()

CREATE TYPE job_status AS ENUM (
    'pending',
    'claimed',
    'succeeded',
    'failed',
    'dead_letter'
);

CREATE TABLE jobs (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_type         TEXT NOT NULL,
    payload          JSONB NOT NULL,
    status           job_status NOT NULL DEFAULT 'pending',
    priority         INT NOT NULL DEFAULT 0,
    idempotency_key  TEXT UNIQUE,

    run_at           TIMESTAMPTZ NOT NULL DEFAULT now(),

    attempts         INT NOT NULL DEFAULT 0,
    max_attempts     INT NOT NULL DEFAULT 5,

    claimed_by       TEXT,
    claimed_at       TIMESTAMPTZ,
    lease_expires_at TIMESTAMPTZ,

    last_error       TEXT,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Partial index: only indexes rows that are actually claimable.
-- Keeps the claim query fast even as succeeded/dead_letter rows pile up.
CREATE INDEX idx_jobs_claimable ON jobs (priority DESC, run_at)
    WHERE status = 'pending';
