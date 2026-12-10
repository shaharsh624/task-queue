// The data shapes for a unit of work. No logic here — same idea as a
// pure "models" or "types" file you'd have in any TS backend. This file
// answers "what IS a job", not "what can you DO with one" (that's
// store.ts).

export type JobStatus =
  | "pending"
  | "claimed"
  | "succeeded"
  | "failed"
  | "dead_letter"
  | "cancelled"; // user-initiated, from pending only (migration 0003)

// Single source of truth for iterating statuses (stats, validation).
// `satisfies` makes the compiler fail if this list and JobStatus drift.
export const JOB_STATUSES = [
  "pending",
  "claimed",
  "succeeded",
  "failed",
  "dead_letter",
  "cancelled",
] as const satisfies readonly JobStatus[];

// Mirrors the `jobs` table row exactly, column for column.
export interface Job {
  id: string; // UUID as a string — Node has no native UUID type
  jobType: string;
  payload: unknown; // raw JSON payload; the specific job handler knows its shape
  status: JobStatus;
  priority: number;
  idempotencyKey: string | null;

  runAt: Date;

  attempts: number;
  maxAttempts: number;

  claimedBy: string | null;
  claimedAt: Date | null;
  leaseExpiresAt: Date | null;

  lastError: string | null;

  // Phase 8: jobs sharing a partitionKey run one at a time, in
  // partitionSeq order (= enqueue commit order). Both null for unkeyed jobs.
  partitionKey: string | null;
  partitionSeq: number | null;

  // Phase 9: what the successful run produced (null until it succeeds),
  // and the job that created this one (fanout children), if any.
  result: unknown;
  parentJobId: string | null;

  createdAt: Date;
  updatedAt: Date;
}

// Deliberately a separate, smaller type from Job — same reasoning as
// before: the caller enqueueing a job should not be able to set status,
// attempts, or id. Those fields simply don't exist on this type, so
// there's nothing to accidentally set.
export interface NewJob {
  jobType: string;
  payload: unknown;
  priority?: number; // optional — defaults applied in the store layer
  idempotencyKey?: string | null;
  runAt?: Date; // omitted means "now"
  // Alternative to runAt: run this many ms from now, measured on the
  // DATABASE clock (runAt is whatever clock the caller has). Mutually
  // exclusive with runAt.
  delayMs?: number;
  maxAttempts?: number;
  // Serialize with every other job that has the same key: at most one of
  // them runs at a time, in enqueue order. Omit for no ordering.
  partitionKey?: string | null;
  // Set by the fanout executor on the children it creates. Not accepted
  // from the HTTP API: lineage is recorded by the system, not claimed.
  parentJobId?: string | null;
}

// ---- Phase 9: job types as data ----

export const JOB_TYPE_KINDS = ["code", "http", "email", "script", "sql", "fanout"] as const;
export type JobTypeKind = (typeof JOB_TYPE_KINDS)[number];

// A row of job_types. `config` is kind-specific and validated by
// src/executors/validate.ts (shape) before it's stored, and again by the
// executor when a job runs (the row may have been written by hand).
export interface JobTypeDef {
  name: string;
  kind: JobTypeKind;
  config: Record<string, unknown>;
  description: string;
  defaultPriority: number;
  defaultMaxAttempts: number;
  timeoutMs: number;
  paused: boolean;
  // Phase 10: retry policy. null = the global default (base 2s, cap 5 min).
  retryBaseMs: number | null;
  retryMaxMs: number | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface NewJobTypeDef {
  name: string;
  kind: JobTypeKind;
  config?: Record<string, unknown>;
  description?: string;
  defaultPriority?: number;
  defaultMaxAttempts?: number;
  timeoutMs?: number;
  paused?: boolean;
  retryBaseMs?: number | null;
  retryMaxMs?: number | null;
}

// `satisfies` above only proves every listed value is a real status;
// this proves the reverse (no status was left out of the list).
type MissingStatuses = Exclude<JobStatus, (typeof JOB_STATUSES)[number]>;
const _allStatusesListed: [MissingStatuses] extends [never] ? true : never = true;
void _allStatusesListed;

export type JobStats = Record<JobStatus, number>;

export interface ListJobsQuery {
  status?: JobStatus;
  limit: number;
  offset: number;
}

export interface JobPage {
  jobs: Job[];
  total: number; // count matching the filter, ignoring limit/offset
}

// Result of a user-initiated state transition (cancel, retry). These
// can legitimately fail for two different reasons the caller needs to
// tell apart: the job doesn't exist (404) vs. it exists but is in the
// wrong state for this transition (409). A plain `Job | null` would
// collapse those.
export type TransitionResult =
  | { ok: true; job: Job }
  | { ok: false; reason: "not_found" }
  | { ok: false; reason: "invalid_state"; currentStatus: JobStatus };

// ---- Phase 7: history, metrics, DLQ replay ----

// One row of a job's transition history (table job_events). Written by
// a database trigger in the same transaction as the transition, so a
// job's events always explain its current status.
export type JobEventKind =
  | "enqueued"
  | "claimed"
  | "succeeded"
  | "retry_scheduled" // handler failed, requeued with backoff (fail())
  | "dead_lettered" // handler failed terminally or ran out of attempts (fail())
  | "lease_expired" // worker went silent; reaper requeued or dead-lettered it
  | "cancelled"
  | "replayed" // dead_letter -> pending by an operator
  | "backfilled" // synthetic first event for jobs older than the history table
  | "status_changed"; // any other transition (e.g. a manual UPDATE)

export interface JobEvent {
  id: number;
  jobId: string;
  event: JobEventKind;
  fromStatus: JobStatus | null;
  toStatus: JobStatus;
  attempt: number;
  workerId: string | null;
  error: string | null;
  durationMs: number | null; // for transitions out of 'claimed'
  at: Date;
}

// A point-in-time snapshot, computed from the database, so every API
// replica reports the same numbers and nothing resets on restart.
export interface QueueMetrics {
  jobsByStatus: JobStats;
  // Monotonic totals per event kind since the history table began.
  eventsTotal: Partial<Record<JobEventKind, number>>;
  // Age of the oldest job that is pending AND due (run_at <= now):
  // the queue's lag. 0 when nothing is waiting. Future-dated jobs don't
  // count; they aren't late.
  oldestReadySeconds: number;
  window: {
    seconds: number;
    succeeded: number;
    retried: number;
    deadLettered: number;
    leaseExpired: number;
    // Run time of successful runs (claim -> succeeded) in the window.
    runMs: { p50: number | null; p95: number | null; p99: number | null; count: number; sum: number };
  };
  deadLetterByType: { jobType: string; count: number }[];
}

export interface ReplayFilter {
  jobType?: string; // only dead letters of this type; omitted = all types
  limit: number; // at most this many per call (oldest dead letters first)
}

// ---- API keys (Phase 10) ----

// Each role includes everything the roles before it can do.
export const API_ROLES = ["viewer", "operator", "admin"] as const;
export type ApiRole = (typeof API_ROLES)[number];

export function roleAtLeast(have: ApiRole, need: ApiRole): boolean {
  return API_ROLES.indexOf(have) >= API_ROLES.indexOf(need);
}

// What the store keeps about a key. Never the key itself: only its hash.
export interface ApiKey {
  id: string;
  name: string;
  role: ApiRole;
  keyPrefix: string;
  createdAt: Date;
  lastUsedAt: Date | null;
  revokedAt: Date | null;
}

export interface NewApiKey {
  name: string;
  role: ApiRole;
  keyHash: string; // sha256 hex of the plaintext key
  keyPrefix: string;
}
