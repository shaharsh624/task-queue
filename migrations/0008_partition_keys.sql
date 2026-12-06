-- Phase 8: partitioning by key (ordered, one-at-a-time execution per key).
--
-- Contract: jobs that share a partition_key run ONE AT A TIME, in the
-- order their enqueue COMMITTED. Jobs without a key are unaffected.
-- Typical keys: "account:42", "order:9f1c", "tenant:acme".
--
-- How each half is enforced:
--   * Order: partition_seq comes from a global sequence, taken while
--     holding a per-key advisory lock that lives until the enqueue
--     commits (see insertJob). So within one key, seq order IS commit
--     order. Without the lock a slow enqueue could take seq 10, commit
--     after seq 11, and jump ahead of a job that was already visible.
--   * One at a time: claim() only picks a keyed job if no job in its key
--     is claimed and no OLDER job in its key is pending. That is a
--     read-then-write rule, so it is backed by the unique index below,
--     which makes a second claimed row per key impossible no matter how
--     the rule gets raced (e.g. a DLQ replay committing an old job while
--     a claim of a newer one is still in flight).
--
-- A pending head that is waiting out a retry backoff still blocks its
-- key: strict ordering means job N+1 never overtakes job N. The key
-- unblocks when the head succeeds, dead-letters or is cancelled.

ALTER TABLE jobs
    ADD COLUMN partition_key TEXT,
    ADD COLUMN partition_seq BIGINT;

ALTER TABLE jobs
    ADD CONSTRAINT jobs_partition_seq_iff_key
    CHECK ((partition_key IS NULL) = (partition_seq IS NULL));

CREATE SEQUENCE job_partition_seq;

-- The invariant itself, enforced by the database.
CREATE UNIQUE INDEX uq_jobs_one_claimed_per_partition
    ON jobs (partition_key)
    WHERE status = 'claimed';

-- "Is there an older pending job in my key?" probe used by claim().
CREATE INDEX idx_jobs_partition_pending
    ON jobs (partition_key, partition_seq)
    WHERE status = 'pending';
