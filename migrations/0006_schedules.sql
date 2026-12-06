-- Phase 6: recurring (cron) schedules. A schedule doesn't run anything
-- itself; the scheduler process turns each due slot into an ordinary
-- job through the normal enqueue path.
CREATE TABLE schedules (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name         TEXT NOT NULL UNIQUE,          -- stable handle for upserts and the API
    cron_expr    TEXT NOT NULL,
    timezone     TEXT NOT NULL DEFAULT 'UTC',

    -- Template for the jobs it enqueues.
    job_type     TEXT NOT NULL,
    payload      JSONB NOT NULL DEFAULT '{}',
    priority     INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 5,

    enabled      BOOLEAN NOT NULL DEFAULT true,
    next_run_at  TIMESTAMPTZ,                   -- NULL while disabled
    last_slot    TIMESTAMPTZ,                   -- the slot most recently fired
    last_job_id  UUID,                          -- the job that slot produced
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The scheduler's only query: "which enabled schedules are due?"
CREATE INDEX idx_schedules_due ON schedules (next_run_at) WHERE enabled;
