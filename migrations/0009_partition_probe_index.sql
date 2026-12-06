-- Phase 8: make claim()'s "older job in my key?" probe immune to stale
-- statistics. Found by the load test.
--
-- 0008's probe index was partial on status = 'pending', the same
-- predicate as idx_jobs_claimable. So the planner could legally answer
-- the probe by walking idx_jobs_claimable (every pending job) and
-- filtering on partition_key. A queue's status mix swings from "nothing
-- pending" to "thousands pending" in one burst. If ANALYZE last ran
-- while the queue was idle, the planner believes ~0 rows are pending,
-- that walk looks free, and it wins. Reproduced: ANALYZE on an idle
-- queue, then a 4000-job keyed burst. Every probe read ~3000 rows
-- (~1ms each), against microseconds for the index seek.
--
-- Fix: the probe now asks for an older UNFINISHED job (pending or
-- claimed), served by an index with exactly that predicate.
-- `status IN ('pending','claimed')` does not imply `status = 'pending'`,
-- so idx_jobs_claimable is no longer a legal plan for the probe, whatever
-- the statistics say. Same semantics: an older claimed job already blocks
-- the key through the "anything claimed in my key?" check.

DROP INDEX idx_jobs_partition_pending;

CREATE INDEX idx_jobs_partition_unfinished
    ON jobs (partition_key, partition_seq)
    WHERE status IN ('pending', 'claimed');
