-- Phase 9: job types as data.
--
-- A job type is either
--   * kind 'code':   run by a handler registered in code (src/handlers).
--                    The row only carries metadata: defaults, timeout,
--                    pause. The handler itself must exist in the worker.
--   * any other kind ('http', 'email', 'script', 'sql', 'fanout'):
--                    run by a built-in executor, configured entirely by
--                    `config` (templates filled from the job's payload).
--                    No code change needed to add one.
--
-- A registered code handler always wins over a row of the same name, so
-- a row can never silently replace deployed code.
--
-- Defaults apply at enqueue when the caller doesn't set the field.
-- timeout_ms bounds a single run (the worker aborts it). paused = workers
-- don't claim this type's jobs; they stay pending until resumed. A
-- paused keyed job still heads its partition, so it holds the key (strict
-- order, same as a head waiting out a retry backoff).
--
-- Jobs reference a type by name only (no FK): deleting a type doesn't
-- touch existing jobs; their next run dead-letters as "no handler".

CREATE TABLE job_types (
    name                 TEXT PRIMARY KEY
                         CHECK (name ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$'),
    kind                 TEXT NOT NULL
                         CHECK (kind IN ('code', 'http', 'email', 'script', 'sql', 'fanout')),
    config               JSONB NOT NULL DEFAULT '{}',
    description          TEXT NOT NULL DEFAULT '',
    default_priority     INT NOT NULL DEFAULT 0,
    default_max_attempts INT NOT NULL DEFAULT 5 CHECK (default_max_attempts BETWEEN 1 AND 100),
    timeout_ms           INT NOT NULL DEFAULT 30000 CHECK (timeout_ms BETWEEN 100 AND 3600000),
    paused               BOOLEAN NOT NULL DEFAULT false,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The demo handlers that ship in src/handlers/demo.ts.
INSERT INTO job_types (name, kind, description) VALUES
    ('example.job', 'code', 'Demo handler: sleeps PROCESS_TIME_MS'),
    ('email.send',  'code', 'Demo handler: sleeps PROCESS_TIME_MS (no real email; see the email kind)'),
    ('stress.test', 'code', 'Demo handler used by the stress and load tests');
