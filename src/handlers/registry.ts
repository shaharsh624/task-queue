import { EffectOutcome, EffectTx } from "../store/store";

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

  // Apply a side effect at most once per job, no matter how many times
  // the job is delivered. `apply` gets a transaction: do local
  // (same-database) effects through `tx` and they become exactly-once.
  // Names must be stable across runs ("charge", "send-welcome-email"),
  // never random or time-based: the name IS the idempotency key.
  once<T>(effectName: string, apply: (tx: EffectTx) => Promise<T>): Promise<EffectOutcome<T>>;

  // For effects OUTSIDE this database (HTTP APIs, email): a stable key
  // to send as the downstream idempotency key (e.g. Stripe's
  // Idempotency-Key header). The ledger can't atomically commit with a
  // remote system, so a crash between "API call succeeded" and "ledger
  // committed" re-calls the API on the next delivery. The downstream's
  // own dedupe on this key is what makes that safe.
  effectKey(effectName: string): string;
}

// Handlers must be idempotent (invariant 2): the same job can run more
// than once, after a crash or a lost lease.
// Whatever the handler resolves to is stored as the job's result
// (Phase 9). Must be JSON-serializable; resolve nothing for no result.
export type JobHandler = (payload: unknown, ctx: HandlerContext) => Promise<unknown>;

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
