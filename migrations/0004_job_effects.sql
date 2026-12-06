-- Phase 5: the effects ledger. One row per side effect a job has
-- committed, keyed by (job_id, effect_name).
--
-- Delivery is at-least-once (a job can run again after a crash, a lost
-- lease, or a dead-letter retry), so a handler can't make "do X" safe
-- on its own. Instead it asks the ledger "has this job already done X?"
-- inside the same transaction that does X. The primary key is what makes
-- that check race-free: two concurrent runs both try to insert the row,
-- and Postgres lets exactly one win.
CREATE TABLE job_effects (
    job_id      UUID NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    effect_name TEXT NOT NULL,
    result      JSONB,          -- what the effect returned; replayed to later runs
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, effect_name)
);
