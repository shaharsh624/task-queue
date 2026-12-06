// Wire-format mirror of the backend's src/job/types.ts. Duplicated on
// purpose: the frontend is a separate package and only ever sees JSON,
// where Dates arrive as ISO strings. If the backend Job shape changes,
// update this file too.

export const JOB_STATUSES = [
  "pending",
  "claimed",
  "succeeded",
  "failed",
  "dead_letter",
  "cancelled",
] as const;

export type JobStatus = (typeof JOB_STATUSES)[number];

export interface Job {
  id: string;
  jobType: string;
  payload: unknown;
  status: JobStatus;
  priority: number;
  idempotencyKey: string | null;
  runAt: string;
  attempts: number;
  maxAttempts: number;
  claimedBy: string | null;
  claimedAt: string | null;
  leaseExpiresAt: string | null;
  lastError: string | null;
  createdAt: string;
  updatedAt: string;
}

export type JobStats = Record<JobStatus, number>;

export interface JobPage {
  jobs: Job[];
  total: number;
  limit: number;
  offset: number;
}

export interface NewJobInput {
  jobType: string;
  payload: unknown;
  priority?: number;
  maxAttempts?: number;
  idempotencyKey?: string;
  delayMs?: number;
}

export interface Schedule {
  id: string;
  name: string;
  cronExpr: string;
  timezone: string;
  jobType: string;
  payload: unknown;
  priority: number;
  maxAttempts: number;
  enabled: boolean;
  nextRunAt: string | null;
  lastSlot: string | null;
  lastJobId: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface ScheduleInput {
  cronExpr: string;
  timezone?: string;
  jobType: string;
  payload?: unknown;
}
