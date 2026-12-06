-- Phase 7: transition history.
--
-- One row per job state transition, written by TRIGGERS on `jobs`, not
-- by application code. Two reasons:
--   1. Complete by construction. Every path that changes a job's status
--      (claim, complete, fail, reaper, cancel, replay, a future method,
--      even a manual UPDATE during an incident) is recorded. An app-level
--      "remember to insert an event" fails silently the first time
--      someone forgets.
--   2. Atomic for free. A row trigger runs inside the statement that
--      changed the job, so the event commits or rolls back with the
--      transition itself (invariant 5). There is no window where a job
--      is in a state its history doesn't explain.
--
-- What a trigger can't see is WHY a transition happened when two causes
-- produce the same (from, to) pair. claimed -> pending is either a
-- handler failure being retried (fail()) or a lease expiring (reaper).
-- The reaper says so by setting a transaction-local GUC,
-- `taskqueue.event_cause`, which overrides the derived event name.
-- SET LOCAL / set_config(..., true) dies with the transaction, so it
-- can't leak onto the next user of a pooled connection.

CREATE TABLE job_events (
    id           BIGSERIAL PRIMARY KEY,
    job_id       UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    event        TEXT NOT NULL,          -- enqueued, claimed, succeeded, retry_scheduled,
                                         -- dead_lettered, lease_expired, cancelled, replayed
    from_status  job_status,             -- NULL only for the first event of a job
    to_status    job_status NOT NULL,
    attempt      INT NOT NULL,           -- jobs.attempts after the transition
    worker_id    TEXT,                   -- who claimed it / who held it when it left 'claimed'
    error        TEXT,                   -- the error that caused this transition, if any
    duration_ms  INT,                    -- for transitions out of 'claimed': how long that run held the job
    at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Per-job history, in order. Transitions of one job are serialized by
-- its row lock, so for a single job, id order IS transition order (ids
-- of DIFFERENT jobs may commit out of order; nothing relies on that).
CREATE INDEX idx_job_events_job ON job_events (job_id, id);
-- Metrics: "events of kind X in the last N seconds".
CREATE INDEX idx_job_events_at ON job_events (at);

CREATE OR REPLACE FUNCTION record_job_event() RETURNS trigger AS $$
DECLARE
    cause TEXT := nullif(current_setting('taskqueue.event_cause', true), '');
    from_s job_status;
    ev TEXT;
BEGIN
    IF TG_OP = 'INSERT' THEN
        from_s := NULL;
        ev := 'enqueued';
    ELSE
        from_s := OLD.status;
        ev := CASE
            WHEN NEW.status = 'claimed'                               THEN 'claimed'
            WHEN NEW.status = 'succeeded'                             THEN 'succeeded'
            WHEN NEW.status = 'cancelled'                             THEN 'cancelled'
            WHEN OLD.status = 'claimed' AND NEW.status = 'pending'     THEN 'retry_scheduled'
            WHEN OLD.status = 'claimed' AND NEW.status = 'dead_letter' THEN 'dead_lettered'
            WHEN OLD.status = 'dead_letter' AND NEW.status = 'pending' THEN 'replayed'
            ELSE 'status_changed'
        END;
        -- Only transitions out of 'claimed' have an ambiguous cause.
        IF cause IS NOT NULL AND OLD.status = 'claimed' THEN
            ev := cause;
        END IF;
    END IF;

    INSERT INTO job_events (job_id, event, from_status, to_status, attempt, worker_id, error, duration_ms)
    VALUES (
        NEW.id,
        ev,
        from_s,
        NEW.status,
        NEW.attempts,
        CASE WHEN NEW.status = 'claimed' THEN NEW.claimed_by
             WHEN TG_OP = 'UPDATE' AND OLD.status = 'claimed' THEN OLD.claimed_by END,
        -- last_error survives success and replay (it's history on the job
        -- row), so only attach it where it is the reason for THIS move.
        CASE WHEN TG_OP = 'UPDATE' AND OLD.status = 'claimed' AND NEW.status <> 'succeeded' THEN NEW.last_error
             WHEN NEW.status = 'cancelled' THEN NEW.last_error END,
        CASE WHEN TG_OP = 'UPDATE' AND OLD.status = 'claimed' AND OLD.claimed_at IS NOT NULL
             THEN (extract(epoch FROM now() - OLD.claimed_at) * 1000)::int END
    );
    RETURN NULL; -- AFTER trigger: return value ignored
END;
$$ LANGUAGE plpgsql;

-- AFTER INSERT does not fire for an idempotent re-enqueue: that path is
-- ON CONFLICT DO UPDATE SET id = jobs.id, which is an UPDATE that never
-- touches status, so neither trigger fires and no phantom event appears.
CREATE TRIGGER job_events_on_insert
    AFTER INSERT ON jobs
    FOR EACH ROW EXECUTE FUNCTION record_job_event();

-- Heartbeats update lease_expires_at only: no event. The WHEN clause also
-- skips status "changes" to the same value.
CREATE TRIGGER job_events_on_status_change
    AFTER UPDATE OF status ON jobs
    FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status)
    EXECUTE FUNCTION record_job_event();

-- Jobs that existed before this migration get one synthetic event, so
-- every job's history is a well-formed chain: it starts from NULL and
-- ends at the job's current status. The chain check in the Phase 7 test
-- relies on that holding for the whole table.
INSERT INTO job_events (job_id, event, from_status, to_status, attempt, worker_id, error, at)
SELECT id, 'backfilled', NULL, status, attempts, claimed_by, last_error, updated_at
FROM jobs;
