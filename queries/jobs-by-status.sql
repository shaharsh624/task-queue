-- Example saved query for the `sql` job kind: job counts per status for
-- one job type. A job type names this file and supplies $1 from the
-- payload, e.g. config { "query": "jobs-by-status.sql",
-- "params": ["{{payload.jobType}}"] }.
--
-- Only files in this folder can be run, and payload values are always
-- bound parameters, never pasted into the SQL.
SELECT status, count(*)::int AS jobs
FROM jobs
WHERE job_type = $1
GROUP BY status
ORDER BY status
