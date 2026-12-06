import { Pool, PoolClient } from "pg";
import {
  JOB_STATUSES,
  Job,
  JobPage,
  JobStats,
  JobStatus,
  ListJobsQuery,
  NewJob,
  TransitionResult,
} from "../job/types";
import { EffectOutcome, EffectTx, LeaseLostError, Store, SweepResult } from "./store";

const DEFAULT_MAX_ATTEMPTS = 5;

export class PostgresStore implements Store {
  // `implements Store` here is a compile-time check TypeScript runs
  // once, right here: if this class is missing a method the interface
  // requires, or has the wrong signature, you get an error on THIS
  // line, not wherever the class gets used. That's slightly different
  // from Go, where the check happens lazily at each usage site — a
  // TS `implements` clause is more upfront about it, closer to what
  // you're probably used to from Java/C#-style interfaces.
  constructor(private pool: Pool) { }

  async enqueue(newJob: NewJob): Promise<Job> {
    // null -> the SQL below substitutes the DB's now(). "Now" must come
    // from ONE clock: claim() compares run_at against Postgres's now(),
    // so stamping it with the app server's clock means any skew delays
    // (or prematurely releases) jobs. Observed: Docker's VM clock ran
    // ~1.6s behind Windows, making fresh jobs unclaimable for 1.6s.
    const runAt = newJob.runAt ?? null;
    const maxAttempts = newJob.maxAttempts ?? DEFAULT_MAX_ATTEMPTS;
    const priority = newJob.priority ?? 0;
    const idempotencyKey = newJob.idempotencyKey ?? null;

    // ON CONFLICT backs idempotent submission: if idempotencyKey
    // already exists, we don't error — we return the existing row.
    // DO UPDATE SET id = jobs.id is a no-op update that lets us use
    // RETURNING either way (a plain DO NOTHING wouldn't return
    // anything from a statement that matched zero new inserts).
    const { rows } = await this.pool.query(
      `INSERT INTO jobs (job_type, payload, priority, idempotency_key, run_at, max_attempts)
       VALUES ($1, $2, $3, $4, COALESCE($5::timestamptz, now()), $6)
       ON CONFLICT (idempotency_key) DO UPDATE SET id = jobs.id
       RETURNING *`,
      [newJob.jobType, JSON.stringify(newJob.payload), priority, idempotencyKey, runAt, maxAttempts]
    );

    return rowToJob(rows[0]);
  }

  // The single most important function in the system — this is what
  // guarantees "no two workers ever claim the same job."
  //
  // Mechanism: SELECT ... FOR UPDATE SKIP LOCKED inside a transaction.
  //   - FOR UPDATE takes a row-level lock on whatever row the SELECT
  //     returns, for the duration of the transaction.
  //   - SKIP LOCKED tells Postgres: if a candidate row is already
  //     locked by another transaction, don't wait for it and don't
  //     error — just skip it and consider the next one.
  //
  // If two workers call claim() at the exact same instant, Postgres
  // itself guarantees they'll never both lock the same row. This is
  // the database doing our concurrency control for us.
  async claim(workerId: string, leaseDurationMs: number): Promise<Job | null> {
    // Explicit client checkout + transaction. Unlike a single
    // this.pool.query(...) call (which grabs a connection, runs one
    // query, returns it to the pool), a transaction needs the SAME
    // connection held across multiple statements — that's why we
    // check out a dedicated `client` here instead of using the pool
    // directly for each query.
    const client: PoolClient = await this.pool.connect();

    try {
      await client.query("BEGIN");

      const selectResult = await client.query(
        `SELECT id FROM jobs
         WHERE status = 'pending' AND run_at <= now()
         ORDER BY priority DESC, run_at ASC
         LIMIT 1
         FOR UPDATE SKIP LOCKED`
      );

      if (selectResult.rows.length === 0) {
        // No job available. Not an error — an empty queue is a
        // normal, expected condition. Roll back (nothing to undo,
        // but keeps the transaction lifecycle clean) and return null.
        await client.query("ROLLBACK");
        return null;
      }

      const jobId = selectResult.rows[0].id;

      const updateResult = await client.query(
        `UPDATE jobs
         SET status = 'claimed',
             claimed_by = $1,
             claimed_at = now(),
             -- DB clock, same as requeueExpiredLeases() compares
             -- against. An app-clock expiry would make leases
             -- shorter or longer by the skew; shorter = double runs.
             lease_expires_at = now() + $2 * interval '1 millisecond',
             attempts = attempts + 1,
             updated_at = now()
         WHERE id = $3
         RETURNING *`,
        [workerId, leaseDurationMs, jobId]
      );

      await client.query("COMMIT");

      return rowToJob(updateResult.rows[0]);
    } catch (err) {
      // If anything above threw, undo everything this transaction did.
      await client.query("ROLLBACK");
      throw err;
    } finally {
      // Always release the connection back to the pool, whether we
      // succeeded, failed, or returned early. This is the TS
      // equivalent of the Go version's `defer tx.Rollback()` safety
      // net — a `finally` block guarantees this runs no matter which
      // path above we took.
      client.release();
    }
  }

  async heartbeat(jobId: string, workerId: string, extendMs: number): Promise<void> {
    const result = await this.pool.query(
      `UPDATE jobs
       SET lease_expires_at = now() + $1 * interval '1 millisecond',
           updated_at = now()
       WHERE id = $2 AND claimed_by = $3 AND status = 'claimed'`,
      [extendMs, jobId, workerId]
    );

    // rowCount === 0 means no row matched id + workerId + claimed
    // status — the lease already expired and someone else claimed it
    // out from under this worker. The worker MUST treat this as "I no
    // longer own this job" and stop processing.
    if (result.rowCount === 0) {
      throw new LeaseLostError(jobId, workerId, "heartbeat");
    }
  }

  async complete(jobId: string, workerId: string, _result?: unknown): Promise<void> {
    const result = await this.pool.query(
      `UPDATE jobs
       SET status = 'succeeded', updated_at = now()
       WHERE id = $1 AND claimed_by = $2 AND status = 'claimed'`,
      [jobId, workerId]
    );

    if (result.rowCount === 0) {
      throw new LeaseLostError(jobId, workerId, "complete");
    }
  }

  // Implements retry-with-backoff, or dead-letter once the retry
  // budget is exhausted, or dead-letter immediately for terminal
  // (non-retryable) errors.
  async fail(
    jobId: string,
    workerId: string,
    errorMessage: string,
    retryable: boolean
  ): Promise<void> {
    const client = await this.pool.connect();

    try {
      await client.query("BEGIN");

      const selectResult = await client.query(
        `SELECT attempts, max_attempts FROM jobs
         WHERE id = $1 AND claimed_by = $2 AND status = 'claimed'
         FOR UPDATE`,
        [jobId, workerId]
      );

      if (selectResult.rows.length === 0) {
        throw new LeaseLostError(jobId, workerId, "fail");
      }

      const { attempts, max_attempts: maxAttempts } = selectResult.rows[0];
      const shouldDeadLetter = !retryable || attempts >= maxAttempts;

      if (shouldDeadLetter) {
        await client.query(
          `UPDATE jobs
           SET status = 'dead_letter', last_error = $1, updated_at = now()
           WHERE id = $2`,
          [errorMessage, jobId]
        );
      } else {
        const backoffMs = backoffWithJitter(attempts);
        await client.query(
          `UPDATE jobs
           SET status = 'pending',
               run_at = now() + $1 * interval '1 millisecond',
               claimed_by = NULL,
               claimed_at = NULL,
               lease_expires_at = NULL,
               last_error = $2,
               updated_at = now()
           WHERE id = $3`,
          [backoffMs, errorMessage, jobId]
        );
      }

      await client.query("COMMIT");
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  // Sweeps CLAIMED jobs whose lease has expired. This does NOT go
  // through fail(): an expired lease isn't a reported failure, it's the
  // ABSENCE of any report (the worker might be dead, or just slow; we
  // can't tell, and don't need to for correctness).
  //
  // But the attempt it consumed is real: claim() incremented `attempts`
  // when the run started. So a job whose final permitted attempt expired
  // is dead-lettered instead of requeued. Without this, a poison job
  // (one that crashes every worker that runs it) cycles
  // claim -> crash -> expire -> requeue forever, taking a worker down
  // each lap, since fail() and its budget check are never reached.
  //
  // One statement, so per row the requeue-or-dead-letter choice and the
  // write are atomic, and concurrent reapers still can't double-process
  // a row (the loser re-checks status = 'claimed' and skips it).
  //
  // On dead-letter, claimed_by/claimed_at are kept: "which worker was
  // running this when it went silent" is the first thing you want when
  // debugging a poison job. Ownership checks also require
  // status = 'claimed', so keeping them grants nothing.
  async requeueExpiredLeases(): Promise<SweepResult> {
    const { rows } = await this.pool.query(
      `WITH swept AS (
         UPDATE jobs
         SET status = CASE WHEN attempts >= max_attempts
                           THEN 'dead_letter'::job_status
                           ELSE 'pending'::job_status END,
             claimed_by = CASE WHEN attempts >= max_attempts THEN claimed_by END,
             claimed_at = CASE WHEN attempts >= max_attempts THEN claimed_at END,
             lease_expires_at = NULL,
             last_error = CASE WHEN attempts >= max_attempts
                               THEN format('lease expired on final attempt (%s/%s): worker likely crashed; dead-lettered',
                                           attempts, max_attempts)
                               ELSE 'lease expired: worker did not complete or heartbeat in time' END,
             updated_at = now()
         WHERE status = 'claimed' AND lease_expires_at < now()
         RETURNING status
       )
       SELECT count(*) FILTER (WHERE status = 'pending')::int     AS requeued,
              count(*) FILTER (WHERE status = 'dead_letter')::int AS dead_lettered
       FROM swept`
    );
    return { requeued: rows[0].requeued, deadLettered: rows[0].dead_lettered };
  }

  async runEffectOnce<T>(
    jobId: string,
    effectName: string,
    apply: (tx: EffectTx) => Promise<T>
  ): Promise<EffectOutcome<T>> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");

      // Claim the effect FIRST, before doing it. This insert is the
      // whole concurrency story:
      //   - no row yet: we insert it and hold its lock until COMMIT;
      //   - a concurrent run's uncommitted row: Postgres makes this
      //     insert WAIT for that transaction. If it commits, we hit the
      //     conflict below and replay; if it rolls back, our insert
      //     proceeds and we apply the effect ourselves;
      //   - a committed row: conflict, replay.
      // Checking first ("SELECT, then apply if missing") would let two
      // runs both see "missing" and both apply.
      const claimed = await client.query(
        `INSERT INTO job_effects (job_id, effect_name) VALUES ($1, $2)
         ON CONFLICT (job_id, effect_name) DO NOTHING
         RETURNING job_id`,
        [jobId, effectName]
      );

      if (claimed.rowCount === 0) {
        const { rows } = await client.query(
          `SELECT result FROM job_effects WHERE job_id = $1 AND effect_name = $2`,
          [jobId, effectName]
        );
        await client.query("COMMIT");
        return { result: rows[0].result as T, replayed: true };
      }

      const tx: EffectTx = {
        query: async (sql, params) => {
          const r = await client.query(sql, params as unknown[] | undefined);
          return { rows: r.rows, rowCount: r.rowCount ?? 0 };
        },
      };
      const result = await apply(tx);

      // Store the result so replays return the same value the first run
      // saw. Round-trip it through JSON here too, so the caller gets the
      // same shape whether this is the first run or a replay.
      const json = JSON.stringify(result ?? null);
      await client.query(
        `UPDATE job_effects SET result = $3 WHERE job_id = $1 AND effect_name = $2`,
        [jobId, effectName, json]
      );
      await client.query("COMMIT");
      return { result: JSON.parse(json) as T, replayed: false };
    } catch (err) {
      // apply() threw (or the DB did): the effect's writes AND the ledger
      // row roll back together, so a later delivery will apply it.
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  async getById(jobId: string): Promise<Job | null> {
    const { rows } = await this.pool.query(`SELECT * FROM jobs WHERE id = $1`, [jobId]);
    if (rows.length === 0) return null;
    return rowToJob(rows[0]);
  }

  async listJobs({ status, limit, offset }: ListJobsQuery): Promise<JobPage> {
    // Same WHERE for both queries so `total` always describes the same
    // set the page was cut from. The two run concurrently on separate
    // pool connections; they can disagree by a few rows under live
    // load, which is fine for a dashboard (not a correctness path).
    const where = status ? `WHERE status = $1` : ``;
    const filterParams = status ? [status] : [];

    const [pageResult, countResult] = await Promise.all([
      this.pool.query(
        `SELECT * FROM jobs ${where}
         ORDER BY created_at DESC, id
         LIMIT $${filterParams.length + 1} OFFSET $${filterParams.length + 2}`,
        [...filterParams, limit, offset]
      ),
      this.pool.query(`SELECT count(*)::int AS total FROM jobs ${where}`, filterParams),
    ]);

    return {
      jobs: pageResult.rows.map(rowToJob),
      total: countResult.rows[0].total,
    };
  }

  async getStats(): Promise<JobStats> {
    const { rows } = await this.pool.query(
      `SELECT status, count(*)::int AS count FROM jobs GROUP BY status`
    );

    // Start from all-zeros so statuses with no rows still appear.
    const stats = Object.fromEntries(JOB_STATUSES.map((s) => [s, 0])) as JobStats;
    for (const row of rows) stats[row.status as JobStatus] = row.count;
    return stats;
  }

  async cancel(jobId: string): Promise<TransitionResult> {
    return this.transition(
      jobId,
      "pending",
      `status = 'cancelled',
       last_error = 'cancelled by user',
       updated_at = now()`
    );
  }

  async retryDeadLetter(jobId: string): Promise<TransitionResult> {
    // Claim columns are already NULL-irrelevant for a dead_letter row,
    // but clear them anyway so the row looks exactly like a fresh
    // pending job to claim() and to anyone reading it.
    return this.transition(
      jobId,
      "dead_letter",
      `status = 'pending',
       attempts = 0,
       run_at = now(),
       claimed_by = NULL,
       claimed_at = NULL,
       lease_expires_at = NULL,
       updated_at = now()`
    );
  }

  // Compare-and-set on status. The single UPDATE ... WHERE status =
  // $from is the whole transition: Postgres row-locks the row for the
  // statement, so two concurrent callers (or a caller racing a worker's
  // claim) cannot both win. No explicit transaction needed — invariant
  // 5 is about multi-statement transitions, and this is one statement.
  //
  // Only when the CAS misses do we read the row again, purely to tell
  // the caller WHY (missing vs. wrong state). That read is advisory:
  // the status it reports may already be stale, but the refusal itself
  // was decided atomically.
  private async transition(
    jobId: string,
    from: JobStatus,
    setClause: string
  ): Promise<TransitionResult> {
    const updated = await this.pool.query(
      `UPDATE jobs SET ${setClause}
       WHERE id = $1 AND status = $2
       RETURNING *`,
      [jobId, from]
    );
    if (updated.rows.length === 1) return { ok: true, job: rowToJob(updated.rows[0]) };

    const current = await this.pool.query(`SELECT status FROM jobs WHERE id = $1`, [jobId]);
    if (current.rows.length === 0) return { ok: false, reason: "not_found" };
    return { ok: false, reason: "invalid_state", currentStatus: current.rows[0].status };
  }
}

// Centralizes the DB row -> Job mapping (snake_case columns -> camelCase
// fields) so every method above doesn't repeat this translation.
function rowToJob(row: any): Job {
  return {
    id: row.id,
    jobType: row.job_type,
    payload: row.payload,
    status: row.status,
    priority: row.priority,
    idempotencyKey: row.idempotency_key,
    runAt: row.run_at,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    claimedBy: row.claimed_by,
    claimedAt: row.claimed_at,
    leaseExpiresAt: row.lease_expires_at,
    lastError: row.last_error,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

// Exponential backoff: base * 2^attempts, plus random jitter to avoid a
// thundering herd of retries all firing at the same instant.
function backoffWithJitter(attempts: number): number {
  const baseMs = 2000;
  let backoffMs = baseMs * Math.pow(2, attempts); // 2s, 4s, 8s, 16s...
  const capMs = 5 * 60 * 1000;
  if (backoffMs > capMs) backoffMs = capMs;

  const jitter = backoffMs * 0.2 * Math.random();
  return backoffMs + jitter;
}
