import {
  ApiKey,
  Job,
  JobEvent,
  JobPage,
  JobStats,
  JobTypeDef,
  ListJobsQuery,
  NewApiKey,
  NewJob,
  NewJobTypeDef,
  QueueMetrics,
  ReplayFilter,
  TransitionResult,
} from "../job/types";
import { FiredSlot, NewSchedule, Schedule } from "../schedule/types";

// The persistence contract for the task queue. Nothing in this file
// imports `pg` or knows about SQL — same idea as the Go version's
// store.go: this is the seam that would let you swap Postgres for
// something else without touching the worker loop or CLI, since both
// of those only ever talk to this interface, never to PostgresStore
// directly.
// Thrown by heartbeat/complete/fail when the caller no longer owns the
// job (lease expired and it was requeued or re-claimed). Part of the
// contract, not a Postgres detail: the worker must tell "I lost the
// lease, stop" apart from "the DB hiccuped, try again", and those two
// call for opposite reactions.
export class LeaseLostError extends Error {
  constructor(
    public readonly jobId: string,
    public readonly workerId: string,
    operation: string
  ) {
    super(`${operation}: job ${jobId} not owned by worker ${workerId} (lease expired or job re-claimed)`);
    this.name = "LeaseLostError";
  }
}

export interface SweepResult {
  requeued: number;
  deadLettered: number;
}

// The slice of a database transaction an effect gets to use. Shaped
// like a SQL client on purpose (local effects ARE SQL), but declared
// here so handler code depends on this contract, never on `pg`.
// Don't BEGIN/COMMIT inside it: runEffectOnce owns the transaction.
export interface EffectTx {
  query<R = any>(sql: string, params?: unknown[]): Promise<{ rows: R[]; rowCount: number }>;
  // Enqueue a job inside the effect's transaction (Phase 9, fanout): the
  // child jobs and the ledger row commit together, so a re-delivered
  // parent can't create a second set. Same insert path as enqueue().
  // Call sequentially (one connection), not with Promise.all.
  enqueue(newJob: NewJob): Promise<Job>;
}

export interface EffectOutcome<T> {
  result: T; // JSON round-tripped, identical on first run and replays
  replayed: boolean; // true = an earlier run already applied it; apply() was NOT called
}

export interface Store {
  // Durably persists a new job. If idempotencyKey matches an existing
  // job, returns that existing job instead of creating a duplicate.
  enqueue(newJob: NewJob): Promise<Job>;

  // Atomically finds one PENDING job whose runAt has arrived, marks it
  // CLAIMED with a lease, and returns it. Returns null — not a thrown
  // error — if no job is available; an empty queue is a normal
  // condition, not a failure.
  claim(workerId: string, leaseDurationMs: number): Promise<Job | null>;

  // Extends the lease on a job the worker is still actively processing.
  // Throws if the caller no longer owns the lease (it expired and
  // someone else claimed it) — the worker must catch this and abandon
  // work if so.
  heartbeat(jobId: string, workerId: string, extendMs: number): Promise<void>;

  // Marks a job SUCCEEDED and stores what the run produced (Phase 9).
  // `result` must be JSON-serializable; undefined is stored as NULL.
  complete(jobId: string, workerId: string, result?: unknown): Promise<void>;

  // Marks a job FAILED. Depending on retry budget and `retryable`,
  // either re-queues (with backoff) or moves to dead_letter.
  // Backoff follows the job type's retry policy (Phase 10), and is at
  // least opts.retryAfterMs (capped at 1 hour) when the downstream said
  // when to come back.
  fail(
    jobId: string,
    workerId: string,
    errorMessage: string,
    retryable: boolean,
    opts?: FailOptions
  ): Promise<FailOutcome>;

  // Sweeps CLAIMED jobs whose lease has expired: requeues them, or
  // dead-letters them if the expired run was their last permitted
  // attempt (attempts >= maxAttempts). This is what the reaper calls on
  // a timer.
  requeueExpiredLeases(): Promise<SweepResult>;

  // Fetches a single job for status queries.
  getById(jobId: string): Promise<Job | null>;

  // ---- Effects ledger (Phase 5) ----

  // Runs `apply` at most once per (jobId, effectName), ever, across all
  // deliveries of the job, including concurrent ones and dead-letter
  // replays. `apply` runs inside a transaction together with the ledger
  // write, so a local (same-database) effect and its "done" marker
  // commit or roll back together: exactly-once for that effect.
  //
  // If `apply` throws, nothing is recorded and a later run will apply it.
  // If the effect has already been applied, `apply` is skipped and the
  // stored result is returned with replayed = true.
  //
  // Deliberately NOT fenced on lease ownership: the effect is keyed by
  // job, not by worker, so it doesn't matter which delivery applies it,
  // only that exactly one does.
  runEffectOnce<T>(
    jobId: string,
    effectName: string,
    apply: (tx: EffectTx) => Promise<T>
  ): Promise<EffectOutcome<T>>;

  // ---- Operator / dashboard surface (Phase 2.5) ----

  // Newest-first page of jobs, optionally filtered by status.
  listJobs(query: ListJobsQuery): Promise<JobPage>;

  // Count of jobs in every status. Statuses with zero jobs are present
  // with 0, so callers never have to handle missing keys.
  getStats(): Promise<JobStats>;

  // pending -> cancelled. Only pending jobs can be cancelled: a claimed
  // job is owned by a worker's lease, and yanking it from under the
  // worker would break invariant 3. Cancelling in-flight work needs
  // cooperative cancellation (worker checks on heartbeat), which is a
  // later phase.
  cancel(jobId: string): Promise<TransitionResult>;

  // dead_letter -> pending, with a fresh retry budget (attempts = 0)
  // and run_at = now. last_error is kept so the history isn't lost.
  retryDeadLetter(jobId: string): Promise<TransitionResult>;

  // ---- Schedules (Phase 6) ----

  // Creates or replaces the schedule with this name (declarative: PUT
  // the same definition twice and nothing changes). next_run_at is kept
  // when cron, timezone and enabled are unchanged, so re-applying a
  // config never skips a slot; otherwise it is recomputed from now.
  // Throws InvalidScheduleError for a bad cron expression or timezone.
  upsertSchedule(input: NewSchedule): Promise<Schedule>;

  listSchedules(): Promise<Schedule[]>;

  // Disabling clears next_run_at. Enabling computes the next slot after
  // NOW: slots missed while disabled are not backfilled. Returns null if
  // no schedule has this name.
  setScheduleEnabled(name: string, enabled: boolean): Promise<Schedule | null>;

  // Jobs it already enqueued are untouched. Returns false if not found.
  deleteSchedule(name: string): Promise<boolean>;

  // The scheduler's tick. For up to `limit` due schedules, atomically:
  // enqueue one job for the due slot (idempotency key
  // schedule:<id>:<slot>, run_at = slot) and advance next_run_at to the
  // first slot after now. Missed slots are COALESCED into that one job,
  // not replayed. Safe to call from several schedulers at once (due rows
  // are locked with SKIP LOCKED, and the idempotency key backs it up).
  fireDueSchedules(limit: number): Promise<FiredSlot[]>;

  // ---- Observability (Phase 7) ----

  // The job's transition history, oldest first. Recorded atomically with
  // each transition, so the last event's toStatus is always the job's
  // current status. Empty if the job doesn't exist.
  getJobEvents(jobId: string): Promise<JobEvent[]>;

  // Queue health snapshot; `windowSeconds` bounds the rate and latency
  // figures (e.g. 300 = last 5 minutes).
  getMetrics(windowSeconds: number): Promise<QueueMetrics>;

  // Bulk dead_letter -> pending, same reset as retryDeadLetter (fresh
  // attempt budget, run now). Each dead letter is replayed by exactly
  // one call even when several run concurrently: rows are taken with
  // SKIP LOCKED and re-checked, so a second operator clicking "replay
  // all" at the same moment gets the REST, never the same jobs again.
  // Returns the replayed jobs.
  replayDeadLetters(filter: ReplayFilter): Promise<Job[]>;

  // ---- Job types (Phase 9) ----

  listJobTypes(): Promise<JobTypeDef[]>;
  getJobType(name: string): Promise<JobTypeDef | null>;

  // Create or replace by name (declarative, like schedules). Shape of
  // `config` is the caller's job to validate (the API does, with
  // src/executors/validate.ts); the database only checks name and kind.
  upsertJobType(input: NewJobTypeDef): Promise<JobTypeDef>;

  // Paused types' jobs stay pending: claim() skips them. Returns null if
  // no type has this name.
  setJobTypePaused(name: string, paused: boolean): Promise<JobTypeDef | null>;

  // Existing jobs of the type are untouched. Returns false if not found.
  deleteJobType(name: string): Promise<boolean>;

  // Direct children of a job (fanout), oldest first, at most `limit`,
  // plus the total count.
  listChildJobs(parentJobId: string, limit: number): Promise<JobPage>;

  // ---- API keys (Phase 10) ----
  // The store never sees a plaintext key, only its hash.

  createApiKey(input: NewApiKey): Promise<ApiKey>;

  // The live (not revoked) key with this hash, or null. Also records
  // last_used_at, at most once a minute per key so polling dashboards
  // don't turn every read into a write.
  authenticateApiKey(keyHash: string): Promise<ApiKey | null>;

  listApiKeys(): Promise<ApiKey[]>;

  // Marks it revoked (the row stays, for the record). Returns null if no
  // key has this id; revoking twice keeps the first revoked_at.
  revokeApiKey(id: string): Promise<ApiKey | null>;
}

export interface FailOptions {
  retryAfterMs?: number;
}

export type FailOutcome =
  | { outcome: "retry"; delayMs: number }
  | { outcome: "dead_letter" };

