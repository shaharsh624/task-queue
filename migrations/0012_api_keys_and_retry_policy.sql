-- Phase 10: authentication for the API/dashboard, and per-type retry policy.
--
-- API keys. A key is 'tq_' + 32 random bytes (base64url), shown to its
-- creator exactly once. Only its SHA-256 is stored: a leaked database
-- (or backup) doesn't leak working keys. The key is high-entropy random,
-- so a fast unsalted hash is enough (nothing to brute-force, unlike a
-- password); a slow KDF would only add latency to every request.
--
-- Roles, each including the ones below it:
--   viewer    read everything (jobs, history, metrics, types, schedules)
--   operator  + run things: enqueue, cancel, retry, DLQ replay,
--             pause/resume types and schedules
--   admin     + change what runs: create/edit/delete job types and
--             schedules, manage API keys
-- Editing a job type is the dangerous power (it decides what requests,
-- emails and scripts the workers run), so it's admin-only.
--
-- Revoking sets revoked_at (kept for the audit trail); a revoked key
-- stops working on the next request, there's no cache.

CREATE TABLE api_keys (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name         TEXT NOT NULL CHECK (length(name) BETWEEN 1 AND 100),
    role         TEXT NOT NULL CHECK (role IN ('viewer', 'operator', 'admin')),
    key_hash     TEXT NOT NULL UNIQUE CHECK (key_hash ~ '^[0-9a-f]{64}$'),
    key_prefix   TEXT NOT NULL, -- first characters, to tell keys apart in lists
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_used_at TIMESTAMPTZ,
    revoked_at   TIMESTAMPTZ
);

-- Per-type retry policy. NULL = the global default (base 2s, cap 5 min).
-- The delay before retry N is base * 2^N, capped, plus up to 20% jitter;
-- a downstream's Retry-After raises it further (see fail()).
ALTER TABLE job_types
    ADD COLUMN retry_base_ms INT CHECK (retry_base_ms BETWEEN 10 AND 3600000),
    ADD COLUMN retry_max_ms  INT CHECK (retry_max_ms BETWEEN 10 AND 86400000),
    ADD CONSTRAINT job_types_retry_range CHECK (
        retry_base_ms IS NULL OR retry_max_ms IS NULL OR retry_max_ms >= retry_base_ms
    );
