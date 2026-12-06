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
