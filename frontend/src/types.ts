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
  // Jobs sharing a partitionKey run one at a time, in partitionSeq order.
  partitionKey: string | null;
  partitionSeq: number | null;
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
  partitionKey?: string;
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

// ---- Phase 7 ----

export type JobEventKind =
  | "enqueued"
  | "claimed"
  | "succeeded"
  | "retry_scheduled"
  | "dead_lettered"
  | "lease_expired"
  | "cancelled"
  | "replayed"
  | "backfilled"
  | "status_changed";

export interface JobEvent {
  id: number;
  jobId: string;
  event: JobEventKind;
  fromStatus: JobStatus | null;
  toStatus: JobStatus;
  attempt: number;
  workerId: string | null;
  error: string | null;
  durationMs: number | null;
  at: string;
}

export interface QueueMetrics {
  jobsByStatus: JobStats;
  eventsTotal: Partial<Record<JobEventKind, number>>;
  oldestReadySeconds: number;
  window: {
    seconds: number;
    succeeded: number;
    retried: number;
    deadLettered: number;
    leaseExpired: number;
    runMs: { p50: number | null; p95: number | null; p99: number | null; count: number; sum: number };
  };
  deadLetterByType: { jobType: string; count: number }[];
}
