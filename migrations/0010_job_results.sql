-- Phase 9: job results and parent links.
--
-- result: what the run produced, written by complete() in the same
-- statement that marks the job succeeded (HTTP status + body, a script's
-- exit code + output, a query's rows, a code handler's return value).
-- NULL until the job succeeds. Executors cap what they put here (64 KB
-- bodies/output), and the worker caps the whole value, so one chatty
-- job can't bloat the table.
--
-- parent_job_id: the job that created this one (fanout). Lets the
-- dashboard show "spawned by" and lets you count a fanout's children.
-- ON DELETE SET NULL: deleting a parent (e.g. test cleanup) must not
-- cascade into, or be blocked by, its children.

ALTER TABLE jobs
    ADD COLUMN result JSONB,
    ADD COLUMN parent_job_id UUID REFERENCES jobs(id) ON DELETE SET NULL;

CREATE INDEX idx_jobs_parent ON jobs (parent_job_id) WHERE parent_job_id IS NOT NULL;
