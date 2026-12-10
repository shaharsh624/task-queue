import { Pool, PoolClient } from "pg";
import {
  ApiKey,
  JOB_STATUSES,
  Job,
  JobEvent,
  JobEventKind,
  JobPage,
  JobStats,
  JobStatus,
  JobTypeDef,
  ListJobsQuery,
  NewApiKey,
  NewJob,
  NewJobTypeDef,
  QueueMetrics,
  ReplayFilter,
  TransitionResult,
} from "../job/types";
import { nextFireTime, validateSchedule } from "../schedule/cron";
import { FiredSlot, NewSchedule, Schedule } from "../schedule/types";
import { EffectOutcome, EffectTx, FailOptions, FailOutcome, LeaseLostError, Store, SweepResult } from "./store";

const DEFAULT_MAX_ATTEMPTS = 5;

// Anything that can run a query: the pool (autocommit) or a checked-out
// client inside a transaction. Lets one insert path serve both.
type Queryable = Pick<PoolClient, "query">;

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
    // A keyed insert takes a per-key advisory lock that must be held
    // until COMMIT (that's what makes seq order = commit order), so it
    // needs an explicit transaction. Unkeyed inserts stay one autocommit
    // statement.
    if (newJob.partitionKey == null) return (await insertJob(this.pool, newJob)).job;
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const { job } = await insertJob(client, newJob);
      await client.query("COMMIT");
      return job;
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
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
    // The head-of-partition rule above reads, then writes, so two claims
    // can in rare races both think a key is free (e.g. a DLQ replay makes
    // an OLD job pending while another worker's claim of a newer job in
    // the same key is still uncommitted). The unique index
    // uq_jobs_one_claimed_per_partition refuses the second claimed row:
    // our UPDATE waits for the other claim to commit, then fails with
    // 23505. That is not an error, just a lost race. Retry with a fresh
    // snapshot, which now sees the key as busy and picks something else.
    for (let attempt = 1; ; attempt++) {
      try {
        return await this.claimOnce(workerId, leaseDurationMs);
      } catch (err) {
        if (isPartitionClaimConflict(err) && attempt < 5) continue;
        if (isPartitionClaimConflict(err)) return null; // keep losing: let the poll loop back off
        throw err;
      }
    }
  }

  private async claimOnce(workerId: string, leaseDurationMs: number): Promise<Job | null> {
    // Explicit client checkout + transaction. Unlike a single
    // this.pool.query(...) call (which grabs a connection, runs one
    // query, returns it to the pool), a transaction needs the SAME
    // connection held across multiple statements — that's why we
    // check out a dedicated `client` here instead of using the pool
    // directly for each query.
    const client: PoolClient = await this.pool.connect();

    try {
      await client.query("BEGIN");

      // Phase 8: a keyed job is only eligible if it is the head of its
      // partition: nothing in its key is running, and nothing older in
      // its key is unfinished (even a pending job waiting out a retry
      // backoff, so job N+1 never overtakes job N). Unkeyed jobs skip
      // both probes.
      //
      // The second probe says `status IN ('pending', 'claimed')` on
      // purpose, matching idx_jobs_partition_unfinished exactly. With
      // `status = 'pending'` the planner may answer it by walking
      // idx_jobs_claimable (every pending job), and after an ANALYZE on
      // an idle queue it does: ~1ms per probe under a burst. See
      // migration 0009. Including 'claimed' changes nothing semantically,
      // since the first probe already blocks a key with a claimed job.
      //
      // Phase 9: jobs of a paused type are skipped (they stay pending).
      // A paused keyed job still blocks its key through the probes above:
      // pausing never lets a newer job of the key overtake it.
      const selectResult = await client.query(
        `SELECT j.id FROM jobs j
         WHERE j.status = 'pending' AND j.run_at <= now()
           AND NOT EXISTS (SELECT 1 FROM job_types t WHERE t.name = j.job_type AND t.paused)
           AND (j.partition_key IS NULL OR (
                 NOT EXISTS (SELECT 1 FROM jobs c
                             WHERE c.partition_key = j.partition_key AND c.status = 'claimed')
             AND NOT EXISTS (SELECT 1 FROM jobs p
                             WHERE p.partition_key = j.partition_key AND p.status IN ('pending', 'claimed')
                               AND p.partition_seq < j.partition_seq)))
         ORDER BY j.priority DESC, j.run_at ASC
         LIMIT 1
         FOR UPDATE OF j SKIP LOCKED`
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

  async complete(jobId: string, workerId: string, runResult?: unknown): Promise<void> {
    // The result is written by the same ownership-checked statement as
    // the status, so a worker that lost its lease can't attach a result
    // to a job someone else is now running.
    const result = await this.pool.query(
      `UPDATE jobs
       SET status = 'succeeded', result = $3::jsonb, updated_at = now()
       WHERE id = $1 AND claimed_by = $2 AND status = 'claimed'`,
      [jobId, workerId, runResult === undefined ? null : JSON.stringify(runResult)]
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
    retryable: boolean,
    opts: FailOptions = {}
  ): Promise<FailOutcome> {
    const client = await this.pool.connect();

    try {
      await client.query("BEGIN");

      // The type's retry policy comes along with the row (LEFT JOIN: a
      // job whose type has no row uses the global default). FOR UPDATE
      // OF j locks the job only, not the type.
      const selectResult = await client.query(
        `SELECT j.attempts, j.max_attempts, t.retry_base_ms, t.retry_max_ms
         FROM jobs j LEFT JOIN job_types t ON t.name = j.job_type
         WHERE j.id = $1 AND j.claimed_by = $2 AND j.status = 'claimed'
         FOR UPDATE OF j`,
        [jobId, workerId]
      );

      if (selectResult.rows.length === 0) {
        throw new LeaseLostError(jobId, workerId, "fail");
      }

      const { attempts, max_attempts: maxAttempts, retry_base_ms, retry_max_ms } = selectResult.rows[0];
      const shouldDeadLetter = !retryable || attempts >= maxAttempts;

      let outcome: FailOutcome;
      if (shouldDeadLetter) {
        await client.query(
          `UPDATE jobs
           SET status = 'dead_letter', last_error = $1, updated_at = now()
           WHERE id = $2`,
          [errorMessage, jobId]
        );
        outcome = { outcome: "dead_letter" };
      } else {
        const delayMs = retryDelay(attempts, retry_base_ms, retry_max_ms, opts.retryAfterMs);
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
          [delayMs, errorMessage, jobId]
        );
        outcome = { outcome: "retry", delayMs };
      }

      await client.query("COMMIT");
      return outcome;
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
  //
  // The sweep runs in a transaction only to tag it: the history trigger
  // can't tell "lease expired" from "handler failed" by looking at the
  // row (both are claimed -> pending), so the transaction-local
  // taskqueue.event_cause says so. It is gone at COMMIT.
  async requeueExpiredLeases(): Promise<SweepResult> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      await client.query(`SELECT set_config('taskqueue.event_cause', 'lease_expired', true)`);
      const { rows } = await client.query(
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
      await client.query("COMMIT");
      return { requeued: rows[0].requeued, deadLettered: rows[0].dead_lettered };
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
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
        // Already inside a transaction, so a keyed insert's advisory lock
        // lives until this effect commits, as insertJob requires.
        enqueue: async (newJob) => (await insertJob(client, newJob)).job,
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

  // ---- Schedules ----

  async upsertSchedule(input: NewSchedule): Promise<Schedule> {
    const timezone = input.timezone ?? "UTC";
    const enabled = input.enabled ?? true;
    // Slots are computed from the DB clock, like every other "now".
    const dbNow: Date = (await this.pool.query(`SELECT now() AS now`)).rows[0].now;
    const next = validateSchedule(input.cronExpr, timezone, dbNow); // throws InvalidScheduleError

    const { rows } = await this.pool.query(
      `INSERT INTO schedules (name, cron_expr, timezone, job_type, payload, priority, max_attempts, enabled, next_run_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, CASE WHEN $8 THEN $9::timestamptz END)
       ON CONFLICT (name) DO UPDATE SET
         cron_expr    = EXCLUDED.cron_expr,
         timezone     = EXCLUDED.timezone,
         job_type     = EXCLUDED.job_type,
         payload      = EXCLUDED.payload,
         priority     = EXCLUDED.priority,
         max_attempts = EXCLUDED.max_attempts,
         enabled      = EXCLUDED.enabled,
         -- Re-applying an unchanged timing keeps the pending slot, so a
         -- config push can never skip a run that was about to fire.
         next_run_at  = CASE
           WHEN NOT EXCLUDED.enabled THEN NULL
           WHEN schedules.enabled
                AND schedules.cron_expr = EXCLUDED.cron_expr
                AND schedules.timezone = EXCLUDED.timezone THEN schedules.next_run_at
           ELSE EXCLUDED.next_run_at
         END,
         updated_at   = now()
       RETURNING *`,
      [
        input.name,
        input.cronExpr.trim(),
        timezone,
        input.jobType,
        JSON.stringify(input.payload ?? {}),
        input.priority ?? 0,
        input.maxAttempts ?? DEFAULT_MAX_ATTEMPTS,
        enabled,
        next,
      ]
    );
    return rowToSchedule(rows[0]);
  }

  async listSchedules(): Promise<Schedule[]> {
    const { rows } = await this.pool.query(`SELECT * FROM schedules ORDER BY name`);
    return rows.map(rowToSchedule);
  }

  async setScheduleEnabled(name: string, enabled: boolean): Promise<Schedule | null> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      // Lock the row so a concurrent scheduler tick can't fire it while
      // we're flipping it, and read the DB clock in the same transaction.
      const { rows } = await client.query(
        `SELECT *, now() AS db_now FROM schedules WHERE name = $1 FOR UPDATE`,
        [name]
      );
      if (rows.length === 0) {
        await client.query("ROLLBACK");
        return null;
      }
      const row = rows[0];
      let nextRunAt: Date | null;
      if (!enabled) nextRunAt = null;
      else if (row.enabled) nextRunAt = row.next_run_at; // already on: keep its pending slot
      else nextRunAt = nextFireTime(row.cron_expr, row.timezone, row.db_now); // no backfill

      const updated = await client.query(
        `UPDATE schedules SET enabled = $2, next_run_at = $3, updated_at = now()
         WHERE id = $1 RETURNING *`,
        [row.id, enabled, nextRunAt]
      );
      await client.query("COMMIT");
      return rowToSchedule(updated.rows[0]);
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  async deleteSchedule(name: string): Promise<boolean> {
    const result = await this.pool.query(`DELETE FROM schedules WHERE name = $1`, [name]);
    return (result.rowCount ?? 0) > 0;
  }

  async fireDueSchedules(limit: number): Promise<FiredSlot[]> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");

      // Same claim pattern as jobs: due rows are locked for this
      // transaction, and SKIP LOCKED makes a second scheduler take the
      // NEXT due schedules instead of the same ones. now() is fixed for
      // the whole transaction, so db_now is the instant every decision
      // below is made against.
      const { rows } = await client.query(
        `SELECT *, now() AS db_now FROM schedules
         WHERE enabled AND next_run_at <= now()
         ORDER BY next_run_at
         LIMIT $1
         FOR UPDATE SKIP LOCKED`,
        [limit]
      );

      const fired: FiredSlot[] = [];
      for (const row of rows) {
        const slot: Date = row.next_run_at;

        // The job for this slot. run_at = slot (not now), so a late
        // firing records when it was SUPPOSED to run and sorts ahead of
        // newer work. The idempotency key makes "one job per slot" hold
        // even if this slot is ever fired twice.
        const { job, inserted } = await insertJob(client, {
          jobType: row.job_type,
          payload: row.payload,
          priority: row.priority,
          maxAttempts: row.max_attempts,
          runAt: slot,
          idempotencyKey: `schedule:${row.id}:${slot.toISOString()}`,
        });

        // Next slot strictly after NOW, not after `slot`. If the
        // scheduler was down for an hour on a every-minute schedule,
        // that skips the 59 missed slots instead of enqueuing a burst of
        // 59 stale jobs: missed runs are coalesced into this one.
        const nextRunAt = nextFireTime(row.cron_expr, row.timezone, row.db_now);

        await client.query(
          `UPDATE schedules
           SET next_run_at = $2, last_slot = $3, last_job_id = $4, updated_at = now()
           WHERE id = $1`,
          [row.id, nextRunAt, slot, job.id]
        );
        fired.push({ scheduleName: row.name, slot, jobId: job.id, duplicate: !inserted, nextRunAt });
      }

      // Jobs and schedule advances commit together: a crash mid-tick
      // leaves every slot either fully fired or not fired at all.
      await client.query("COMMIT");
      return fired;
    } catch (err) {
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
    return this.transition(jobId, "dead_letter", REPLAY_SET);
  }

  // ---- Observability (Phase 7) ----

  async getJobEvents(jobId: string): Promise<JobEvent[]> {
    const { rows } = await this.pool.query(
      `SELECT * FROM job_events WHERE job_id = $1 ORDER BY id`,
      [jobId]
    );
    return rows.map(rowToJobEvent);
  }

  async getMetrics(windowSeconds: number): Promise<QueueMetrics> {
    // Independent read-only queries, run concurrently. They may see
    // slightly different instants under load; fine for metrics.
    const [stats, totals, lag, win, dlq] = await Promise.all([
      this.getStats(),
      // A full count per kind. Fine at this scale; at millions of events
      // this wants a rollup table or retention (not built).
      this.pool.query(`SELECT event, count(*)::bigint AS n FROM job_events GROUP BY event`),
      this.pool.query(
        `SELECT coalesce(extract(epoch FROM now() - min(run_at)), 0)::float8 AS s
         FROM jobs WHERE status = 'pending' AND run_at <= now()`
      ),
      this.pool.query(
        `SELECT count(*) FILTER (WHERE event = 'succeeded')::int       AS succeeded,
                count(*) FILTER (WHERE event = 'retry_scheduled')::int AS retried,
                count(*) FILTER (WHERE event = 'dead_lettered'
                                    OR (event = 'lease_expired' AND to_status = 'dead_letter'))::int AS dead_lettered,
                count(*) FILTER (WHERE event = 'lease_expired')::int   AS lease_expired,
                percentile_cont(0.50) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE event = 'succeeded') AS p50,
                percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE event = 'succeeded') AS p95,
                percentile_cont(0.99) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE event = 'succeeded') AS p99,
                coalesce(sum(duration_ms) FILTER (WHERE event = 'succeeded'), 0)::float8 AS run_sum
         FROM job_events
         WHERE at > now() - $1 * interval '1 second'`,
        [windowSeconds]
      ),
      this.pool.query(
        `SELECT job_type, count(*)::int AS n FROM jobs WHERE status = 'dead_letter'
         GROUP BY job_type ORDER BY n DESC, job_type LIMIT 20`
      ),
    ]);

    const eventsTotal: Partial<Record<JobEventKind, number>> = {};
    for (const r of totals.rows) eventsTotal[r.event as JobEventKind] = Number(r.n);
    const w = win.rows[0];
    const num = (v: unknown) => (v === null || v === undefined ? null : Number(v));

    return {
      jobsByStatus: stats,
      eventsTotal,
      oldestReadySeconds: Number(lag.rows[0].s),
      window: {
        seconds: windowSeconds,
        succeeded: w.succeeded,
        retried: w.retried,
        deadLettered: w.dead_lettered,
        leaseExpired: w.lease_expired,
        runMs: { p50: num(w.p50), p95: num(w.p95), p99: num(w.p99), count: w.succeeded, sum: Number(w.run_sum) },
      },
      deadLetterByType: dlq.rows.map((r) => ({ jobType: r.job_type, count: r.n })),
    };
  }

  // One statement. The subquery picks dead letters and row-locks them
  // with SKIP LOCKED, so a concurrent replay picks DIFFERENT rows instead
  // of the same ones. The outer `status = 'dead_letter'` is re-checked
  // against the latest row version, so even a row that was replayed and
  // already claimed by a worker between the two can't be reset again.
  // Without both, two operators clicking "replay all" together would
  // each reset the same jobs, and the second reset could yank a job back
  // to pending from under the worker running it.
  async replayDeadLetters({ jobType, limit }: ReplayFilter): Promise<Job[]> {
    const { rows } = await this.pool.query(
      `UPDATE jobs SET ${REPLAY_SET}
       WHERE id IN (
         SELECT id FROM jobs
         WHERE status = 'dead_letter' AND ($1::text IS NULL OR job_type = $1)
         ORDER BY updated_at, id
         LIMIT $2
         FOR UPDATE SKIP LOCKED
       )
       AND status = 'dead_letter'
       RETURNING *`,
      [jobType ?? null, limit]
    );
    return rows.map(rowToJob);
  }

  // ---- Job types (Phase 9) ----

  async listJobTypes(): Promise<JobTypeDef[]> {
    const { rows } = await this.pool.query(`SELECT * FROM job_types ORDER BY name`);
    return rows.map(rowToJobType);
  }

  async getJobType(name: string): Promise<JobTypeDef | null> {
    const { rows } = await this.pool.query(`SELECT * FROM job_types WHERE name = $1`, [name]);
    return rows.length === 0 ? null : rowToJobType(rows[0]);
  }

  async upsertJobType(input: NewJobTypeDef): Promise<JobTypeDef> {
    const { rows } = await this.pool.query(
      `INSERT INTO job_types (name, kind, config, description, default_priority, default_max_attempts, timeout_ms, paused,
                              retry_base_ms, retry_max_ms)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
       ON CONFLICT (name) DO UPDATE SET
         kind = EXCLUDED.kind,
         config = EXCLUDED.config,
         description = EXCLUDED.description,
         default_priority = EXCLUDED.default_priority,
         default_max_attempts = EXCLUDED.default_max_attempts,
         timeout_ms = EXCLUDED.timeout_ms,
         paused = EXCLUDED.paused,
         retry_base_ms = EXCLUDED.retry_base_ms,
         retry_max_ms = EXCLUDED.retry_max_ms,
         updated_at = now()
       RETURNING *`,
      [
        input.name,
        input.kind,
        JSON.stringify(input.config ?? {}),
        input.description ?? "",
        input.defaultPriority ?? 0,
        input.defaultMaxAttempts ?? DEFAULT_MAX_ATTEMPTS,
        input.timeoutMs ?? 30_000,
        input.paused ?? false,
        input.retryBaseMs ?? null,
        input.retryMaxMs ?? null,
      ]
    );
    return rowToJobType(rows[0]);
  }

  async setJobTypePaused(name: string, paused: boolean): Promise<JobTypeDef | null> {
    const { rows } = await this.pool.query(
      `UPDATE job_types SET paused = $2, updated_at = now() WHERE name = $1 RETURNING *`,
      [name, paused]
    );
    return rows.length === 0 ? null : rowToJobType(rows[0]);
  }

  async deleteJobType(name: string): Promise<boolean> {
    const result = await this.pool.query(`DELETE FROM job_types WHERE name = $1`, [name]);
    return (result.rowCount ?? 0) > 0;
  }

  // ---- API keys (Phase 10) ----

  async createApiKey(input: NewApiKey): Promise<ApiKey> {
    const { rows } = await this.pool.query(
      `INSERT INTO api_keys (name, role, key_hash, key_prefix) VALUES ($1, $2, $3, $4) RETURNING *`,
      [input.name, input.role, input.keyHash, input.keyPrefix]
    );
    return rowToApiKey(rows[0]);
  }

  // One round trip: the lookup, plus (in the same statement, via a
  // data-modifying CTE, which always runs) a last_used_at bump when the
  // previous one is over a minute old. The outer SELECT reads the
  // snapshot from before the bump; last_used_at may lag by up to a
  // minute, which is all it promises.
  async authenticateApiKey(keyHash: string): Promise<ApiKey | null> {
    const { rows } = await this.pool.query(
      `WITH k AS (
         SELECT * FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL
       ), touched AS (
         UPDATE api_keys SET last_used_at = now()
         WHERE id IN (SELECT id FROM k WHERE last_used_at IS NULL OR last_used_at < now() - interval '1 minute')
         RETURNING id
       )
       SELECT * FROM k`,
      [keyHash]
    );
    return rows.length === 0 ? null : rowToApiKey(rows[0]);
  }

  async listApiKeys(): Promise<ApiKey[]> {
    const { rows } = await this.pool.query(
      `SELECT * FROM api_keys ORDER BY revoked_at IS NOT NULL, created_at DESC`
    );
    return rows.map(rowToApiKey);
  }

  async revokeApiKey(id: string): Promise<ApiKey | null> {
    const { rows } = await this.pool.query(
      `UPDATE api_keys SET revoked_at = COALESCE(revoked_at, now()) WHERE id = $1 RETURNING *`,
      [id]
    );
    return rows.length === 0 ? null : rowToApiKey(rows[0]);
  }

  async listChildJobs(parentJobId: string, limit: number): Promise<JobPage> {
    const [page, count] = await Promise.all([
      // Insertion order. A fanout inserts all its children in ONE
      // transaction, so they share created_at (now() is the transaction's
      // start); the id of each child's first history event (a sequence,
      // written by the insert trigger) breaks the tie in insert order.
      this.pool.query(
        `SELECT j.* FROM jobs j
         LEFT JOIN LATERAL (SELECT min(e.id) AS first_event FROM job_events e WHERE e.job_id = j.id) fe ON true
         WHERE j.parent_job_id = $1
         ORDER BY j.created_at, fe.first_event, j.id
         LIMIT $2`,
        [parentJobId, limit]
      ),
      this.pool.query(`SELECT count(*)::int AS total FROM jobs WHERE parent_job_id = $1`, [parentJobId]),
    ]);
    return { jobs: page.rows.map(rowToJob), total: count.rows[0].total };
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

// dead_letter -> pending with a fresh attempt budget, runnable now.
// Claim columns are cleared so the row looks exactly like a fresh
// pending job to claim() and to anyone reading it. last_error is kept:
// it's why the job died, and the history table has the rest.
const REPLAY_SET = `status = 'pending',
       attempts = 0,
       run_at = now(),
       claimed_by = NULL,
       claimed_at = NULL,
       lease_expires_at = NULL,
       updated_at = now()`;

// Centralizes the DB row -> Job mapping (snake_case columns -> camelCase
// fields) so every method above doesn't repeat this translation.
// The one INSERT path for jobs. enqueue() runs it on the pool; the
// scheduler runs it inside its transaction. Scheduled jobs are ordinary
// jobs: same table, same defaults, same idempotency rules.
async function insertJob(db: Queryable, newJob: NewJob): Promise<{ job: Job; inserted: boolean }> {
  if (newJob.runAt !== undefined && newJob.delayMs !== undefined) {
    throw new Error("NewJob: pass runAt or delayMs, not both");
  }
  // "Now" must come from ONE clock: claim() compares run_at against
  // Postgres's now(), so stamping it with the app server's clock means
  // any skew delays (or prematurely releases) jobs. Observed: Docker's
  // VM clock ran ~1.6s behind Windows, making fresh jobs unclaimable for
  // 1.6s. So both "now" and "now + delay" are computed in SQL; only an
  // explicit runAt (a caller-chosen instant) comes from outside.
  const runAt = newJob.runAt ?? null;
  const delayMs = newJob.delayMs ?? 0;
  // null = "not set by the caller": the job type's default applies, then
  // the global one (Phase 9). Resolved in SQL so every insert path
  // (API, scheduler, fanout) gets the same defaults.
  const maxAttempts = newJob.maxAttempts ?? null;
  const priority = newJob.priority ?? null;
  const idempotencyKey = newJob.idempotencyKey ?? null;
  const partitionKey = newJob.partitionKey ?? null;
  const parentJobId = newJob.parentJobId ?? null;

  if (partitionKey !== null) {
    // Serialize enqueues per key until the caller's transaction commits
    // (xact lock), so the seq taken below is ordered like the commits.
    // Hash collisions between keys only add a little serialization;
    // they can't break anything. The caller MUST be in a transaction:
    // on an autocommit connection the lock would end with this statement.
    await db.query(`SELECT pg_advisory_xact_lock($1, hashtext($2))`, [PARTITION_LOCK_NAMESPACE, partitionKey]);
  }

  // ON CONFLICT backs idempotent submission: if idempotencyKey already
  // exists, we don't error; we return the existing row. DO UPDATE SET
  // id = jobs.id is a no-op update that lets RETURNING work either way
  // (DO NOTHING returns no row on conflict). `xmax = 0` is true only for
  // a freshly inserted row (an updated row has a nonzero xmax), which
  // tells the caller whether this call created the job.
  const { rows } = await db.query(
    `INSERT INTO jobs (job_type, payload, priority, idempotency_key, run_at, max_attempts,
                      partition_key, partition_seq, parent_job_id)
     VALUES ($1, $2,
             COALESCE($3::int, (SELECT default_priority FROM job_types WHERE name = $1), 0),
             $4, COALESCE($5::timestamptz, now() + $7 * interval '1 millisecond'),
             COALESCE($6::int, (SELECT default_max_attempts FROM job_types WHERE name = $1), $9::int),
             $8::text, CASE WHEN $8::text IS NULL THEN NULL ELSE nextval('job_partition_seq') END,
             $10::uuid)
     ON CONFLICT (idempotency_key) DO UPDATE SET id = jobs.id
     RETURNING *, (xmax = 0) AS inserted`,
    [
      newJob.jobType,
      JSON.stringify(newJob.payload),
      priority,
      idempotencyKey,
      runAt,
      maxAttempts,
      delayMs,
      partitionKey,
      DEFAULT_MAX_ATTEMPTS,
      parentJobId,
    ]
  );
  return { job: rowToJob(rows[0]), inserted: rows[0].inserted };
}

function rowToJobEvent(row: any): JobEvent {
  return {
    id: Number(row.id), // bigserial arrives as a string from pg
    jobId: row.job_id,
    event: row.event,
    fromStatus: row.from_status,
    toStatus: row.to_status,
    attempt: row.attempt,
    workerId: row.worker_id,
    error: row.error,
    durationMs: row.duration_ms,
    at: row.at,
  };
}

function rowToJobType(row: any): JobTypeDef {
  return {
    name: row.name,
    kind: row.kind,
    config: row.config,
    description: row.description,
    defaultPriority: row.default_priority,
    defaultMaxAttempts: row.default_max_attempts,
    timeoutMs: row.timeout_ms,
    paused: row.paused,
    retryBaseMs: row.retry_base_ms ?? null,
    retryMaxMs: row.retry_max_ms ?? null,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

// key_hash is deliberately not mapped: nothing above the store needs it.
function rowToApiKey(row: any): ApiKey {
  return {
    id: row.id,
    name: row.name,
    role: row.role,
    keyPrefix: row.key_prefix,
    createdAt: row.created_at,
    lastUsedAt: row.last_used_at,
    revokedAt: row.revoked_at,
  };
}

function rowToSchedule(row: any): Schedule {
  return {
    id: row.id,
    name: row.name,
    cronExpr: row.cron_expr,
    timezone: row.timezone,
    jobType: row.job_type,
    payload: row.payload,
    priority: row.priority,
    maxAttempts: row.max_attempts,
    enabled: row.enabled,
    nextRunAt: row.next_run_at,
    lastSlot: row.last_slot,
    lastJobId: row.last_job_id,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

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
    partitionKey: row.partition_key,
    partitionSeq: row.partition_seq === null ? null : Number(row.partition_seq), // bigint arrives as a string
    result: row.result ?? null,
    parentJobId: row.parent_job_id ?? null,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

// First argument of the two-key advisory lock: keeps partition locks in
// their own namespace, apart from any other advisory lock user.
const PARTITION_LOCK_NAMESPACE = 0x7451; // arbitrary, fixed

function isPartitionClaimConflict(err: unknown): boolean {
  const e = err as { code?: string; constraint?: string };
  return e?.code === "23505" && e.constraint === "uq_jobs_one_claimed_per_partition";
}

// Exponential backoff: base * 2^attempts, capped, plus up to 20% random
// jitter so a burst of failures doesn't retry at the same instant.
// Defaults (no per-type policy): base 2s, cap 5 min, so the first retry
// waits 4-4.8s.
export const DEFAULT_RETRY_BASE_MS = 2000;
export const DEFAULT_RETRY_MAX_MS = 5 * 60 * 1000;
// A downstream's Retry-After is honored up to this, even past the type's
// cap (the server knows when it will accept the request), but a hostile
// or buggy "Retry-After: 99999999" can't park a job for years.
export const RETRY_AFTER_CAP_MS = 60 * 60 * 1000;

function retryDelay(
  attempts: number,
  baseMs: number | null,
  maxMs: number | null,
  retryAfterMs: number | undefined
): number {
  const base = baseMs ?? DEFAULT_RETRY_BASE_MS;
  const cap = Math.max(maxMs ?? DEFAULT_RETRY_MAX_MS, base);
  const backoff = Math.min(base * Math.pow(2, attempts), cap);
  const withJitter = backoff + backoff * 0.2 * Math.random();
  if (retryAfterMs === undefined || !(retryAfterMs > 0)) return withJitter;
  return Math.max(withJitter, Math.min(retryAfterMs, RETRY_AFTER_CAP_MS));
}
