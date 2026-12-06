// Data shapes for recurring schedules. Pure data, like job/types.ts.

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
  nextRunAt: Date | null; // null while disabled
  lastSlot: Date | null;
  lastJobId: string | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface NewSchedule {
  name: string;
  cronExpr: string;
  timezone?: string; // default 'UTC'
  jobType: string;
  payload?: unknown;
  priority?: number;
  maxAttempts?: number;
  enabled?: boolean; // default true
}

// One slot the scheduler turned into a job.
export interface FiredSlot {
  scheduleName: string;
  slot: Date; // the cron time this job is for; also its run_at
  jobId: string;
  // true = a job for this exact slot already existed (idempotency key
  // hit), so nothing new was enqueued. Only possible if two firings of
  // the same slot got past the row lock, e.g. after a manual
  // next_run_at rewind.
  duplicate: boolean;
  nextRunAt: Date;
}
