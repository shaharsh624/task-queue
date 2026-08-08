import { Pool, PoolClient } from "pg";
import { Job, NewJob } from "../job/types";
import { Store } from "./store";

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
    const runAt = newJob.runAt ?? new Date();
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
       VALUES ($1, $2, $3, $4, $5, $6)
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
      const leaseExpiresAt = new Date(Date.now() + leaseDurationMs);

      const updateResult = await client.query(
        `UPDATE jobs
         SET status = 'claimed',
             claimed_by = $1,
             claimed_at = now(),
             lease_expires_at = $2,
             attempts = attempts + 1,
             updated_at = now()
         WHERE id = $3
         RETURNING *`,
        [workerId, leaseExpiresAt, jobId]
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
      throw new Error(
        `heartbeat failed: job ${jobId} not owned by worker ${workerId} (lease may have expired)`
      );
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
      throw new Error(`complete failed: job ${jobId} not owned by worker ${workerId}`);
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
        throw new Error(`fail failed: job ${jobId} not owned by worker ${workerId}`);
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

  // Finds all CLAIMED jobs whose lease has expired and returns them to
  // PENDING. This does NOT go through fail() — an expired lease isn't
  // a reported failure, it's the ABSENCE of any report at all (the
  // worker might be dead, or just slow — we can't tell, and don't need
  // to for correctness).
  async requeueExpiredLeases(): Promise<number> {
    const result = await this.pool.query(
      `UPDATE jobs
       SET status = 'pending',
           claimed_by = NULL,
           claimed_at = NULL,
           lease_expires_at = NULL,
           last_error = 'lease expired: worker did not complete or heartbeat in time',
           updated_at = now()
       WHERE status = 'claimed' AND lease_expires_at < now()`
    );
    return result.rowCount ?? 0;
  }

  async getById(jobId: string): Promise<Job | null> {
    const { rows } = await this.pool.query(`SELECT * FROM jobs WHERE id = $1`, [jobId]);
    if (rows.length === 0) return null;
    return rowToJob(rows[0]);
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
