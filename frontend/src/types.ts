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
  // Phase 9: what the successful run produced; the job that created this one.
  result: unknown;
  parentJobId: string | null;
  createdAt: string;
  updatedAt: string;
}

export type JobStats = Record<JobStatus, number>;

// ---- Phase 9: job types ----

export const JOB_TYPE_KINDS = ["code", "http", "email", "script", "sql", "fanout"] as const;
export type JobTypeKind = (typeof JOB_TYPE_KINDS)[number];

export interface JobType {
  name: string;
  kind: JobTypeKind;
  config: Record<string, unknown>;
  description: string;
  defaultPriority: number;
  defaultMaxAttempts: number;
  timeoutMs: number;
  paused: boolean;
  retryBaseMs: number | null;
  retryMaxMs: number | null;
  createdAt: string;
  updatedAt: string;
}

export interface JobTypeInput {
  kind: JobTypeKind;
  config: Record<string, unknown>;
  description?: string;
  defaultPriority?: number;
  defaultMaxAttempts?: number;
  timeoutMs?: number;
  paused?: boolean;
  retryBaseMs?: number | null;
  retryMaxMs?: number | null;
}

export interface JobTypeCatalog {
  kinds: JobTypeKind[];
  scripts: string[];
  queries: string[];
}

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

// ---- Phase 10: API keys ----

export const API_ROLES = ["viewer", "operator", "admin"] as const;
export type ApiRole = (typeof API_ROLES)[number];

export interface Caller {
  keyId: string;
  name: string;
  role: ApiRole;
}

export interface ApiKeyInfo {
  id: string;
  name: string;
  role: ApiRole;
  keyPrefix: string;
  createdAt: string;
  lastUsedAt: string | null;
  revokedAt: string | null;
}

export interface CreatedApiKey extends ApiKeyInfo {
  key: string; // shown once
}
