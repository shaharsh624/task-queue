// The data shapes for a unit of work. No logic here — same idea as a
// pure "models" or "types" file you'd have in any TS backend. This file
// answers "what IS a job", not "what can you DO with one" (that's
// store.ts).

export type JobStatus =
  | "pending"
  | "claimed"
  | "succeeded"
  | "failed"
  | "dead_letter";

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
  maxAttempts?: number;
}
