// Maps a job type to the code that runs it. The worker looks up every
// claimed job here; a type with no handler is a terminal error (no
// amount of retrying will make a handler appear), so it dead-letters on
// its first attempt instead of cycling through backoff.

export interface HandlerContext {
  jobId: string;
  attempt: number; // 1-based: this run's value of jobs.attempts
  maxAttempts: number;
  // Aborted when the worker loses its lease. Long handlers should pass
  // it to anything cancellable (fetch, sleeps, DB queries) so they stop
  // doing work someone else now owns.
  signal: AbortSignal;
}

// Handlers must be idempotent (invariant 2): the same job can run more
// than once, after a crash or a lost lease.
export type JobHandler = (payload: unknown, ctx: HandlerContext) => Promise<void>;

export class HandlerRegistry {
  private handlers = new Map<string, JobHandler>();

  register(jobType: string, handler: JobHandler): void {
    // Silent overwrite would make "which code runs this type" depend on
    // import order. Fail loudly at startup instead.
    if (this.handlers.has(jobType)) {
      throw new Error(`handler for job type '${jobType}' is already registered`);
    }
    this.handlers.set(jobType, handler);
  }

  get(jobType: string): JobHandler | undefined {
    return this.handlers.get(jobType);
  }

  types(): string[] {
    return [...this.handlers.keys()].sort();
  }
}

// Process-wide registry. A module singleton on purpose: extra handler
// modules (e.g. test handlers loaded with `node -r`) register into the
// same instance the worker reads from, without the worker importing them.
export const registry = new HandlerRegistry();
