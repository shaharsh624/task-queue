-- Phase 2.5: a dedicated terminal status for user-cancelled jobs.
--
-- Why not reuse 'failed' with last_error = 'cancelled by user'? Because
-- status is what dashboards, stats and future DLQ/replay logic branch
-- on. Encoding intent in a free-text error column means every consumer
-- has to string-match to tell "a human stopped this" from "it broke".
--
-- ALTER TYPE ... ADD VALUE is append-only and safe on a live table: no
-- rewrite, no lock on existing rows.
ALTER TYPE job_status ADD VALUE IF NOT EXISTS 'cancelled';

-- Backs the dashboard's "newest jobs, filtered by status" list. The
-- existing partial index only covers pending rows.
CREATE INDEX IF NOT EXISTS idx_jobs_status_created ON jobs (status, created_at DESC);
