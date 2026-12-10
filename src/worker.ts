import { Pool } from "pg";
import { ExecutorDeps, runJobType } from "./executors";
import { HandlerContext, registry, RetryAfterError, TerminalError } from "./handlers";
import { Job, JobTypeDef } from "./job/types";
import { PostgresStore } from "./store/postgresStore";
import { LeaseLostError, Store } from "./store/store";
import { logProcessed } from "./test/processedLog";
import { sleep } from "./util/sleep";

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

// Set STRESS_TEST_LOG=1 to record every completion into
// processed_by_log, so a stress-test run can be checked afterward for
// double-claims. Off by default — this is test instrumentation, not
// something the real system needs.
const STRESS_TEST_LOG = process.env.STRESS_TEST_LOG === "1";

// How long a claim is valid without a heartbeat. This is the upper
// bound on how long a crashed worker's job sits stuck before the reaper
// can hand it to someone else. Shorter = faster recovery, but more DB
// writes (heartbeats) and less tolerance for GC pauses / DB blips.
const LEASE_DURATION_MS = envInt("LEASE_DURATION_MS", 30_000, 1_000);

// Renew at 1/3 of the lease: two heartbeats can fail (transient DB
// error, event-loop stall) before the lease actually lapses.
const HEARTBEAT_INTERVAL_MS = envInt(
  "HEARTBEAT_INTERVAL_MS",
  Math.floor(LEASE_DURATION_MS / 3),
  100
);
const POLL_INTERVAL_MS = envInt("POLL_INTERVAL_MS", 1_000, 10);

if (HEARTBEAT_INTERVAL_MS >= LEASE_DURATION_MS) {
  console.error(
    `HEARTBEAT_INTERVAL_MS (${HEARTBEAT_INTERVAL_MS}) must be < LEASE_DURATION_MS (${LEASE_DURATION_MS}), ` +
      `or every lease expires between heartbeats`
  );
  process.exit(1);
}

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);

  const workerId = `worker-${process.pid}`;
  jobTypes.init(store);
  console.log(
    `starting worker ${workerId} (lease=${LEASE_DURATION_MS}ms, heartbeat=${HEARTBEAT_INTERVAL_MS}ms, ` +
      `handlers=${registry.types().join(",")})`
  );
  // A code handler without a job_types row works, but the API won't
  // accept jobs for it (it only knows types in the table). Say so once.
  try {
    const known = new Set((await store.listJobTypes()).map((t) => t.name));
    const missing = registry.types().filter((t) => !known.has(t));
    if (missing.length) {
      console.log(`note: code handlers with no job_types row (API can't enqueue them): ${missing.join(", ")}`);
    }
  } catch (err) {
    console.error("could not list job types:", err);
  }

  // The core worker loop. This is the one place where Node's
  // single-threaded nature is worth naming explicitly: this loop runs
  // one job at a time, sequentially, within this process. To get real
  // PARALLEL workers (the thing Phase 2 needs to actually test the
  // SKIP LOCKED race), we run this same script as multiple separate
  // OS processes — e.g. `node dist/worker.js` in several terminals —
  // rather than trying to parallelize inside one process. That's
  // intentional and matches how Node job-queue systems are actually
  // deployed in production.
  //
  // One-job-at-a-time also matters for lease safety: ownership checks
  // are by worker id, so if this process could hold two claims at once
  // it could re-claim a job its own stale run still holds, and that
  // stale run's complete() would pass the ownership check.
  //
  // eslint-disable-next-line no-constant-condition
  while (true) {
    let job;
    try {
      job = await store.claim(workerId, LEASE_DURATION_MS);
    } catch (claimErr) {
      // Errors from claim() itself (e.g. DB connection blip) — log and
      // keep the loop alive rather than crashing the whole worker.
      console.error("claim error:", claimErr);
      await sleep(POLL_INTERVAL_MS);
      continue;
    }

    if (job === null) {
      // Nothing to do right now — normal "queue empty" case.
      await sleep(POLL_INTERVAL_MS);
      continue;
    }

    console.log(
      `claimed job ${job.id} (type=${job.jobType}, attempt=${job.attempts}/${job.maxAttempts})`
    );

    try {
      await runClaimedJob(store, pool, workerId, job);
    } catch (err) {
      // Reaching here means a store call (complete/fail) hit a DB error.
      // The job is still claimed by us; if we can't report, the lease
      // expires and the reaper requeues it. At-least-once holds.
      console.error(`job ${job.id}: could not record outcome, leaving it to lease expiry:`, err);
    }
  }
}

// Runs one claimed job with a heartbeat alongside, then records the
// outcome. The ownership rule throughout: once we learn the lease is
// gone, we write NOTHING about this job. Someone else may own it now.
async function runClaimedJob(store: Store, pool: Pool, workerId: string, job: Job): Promise<void> {
  const jobId = job.id;
  const heartbeat = startHeartbeat(store, jobId, workerId);

  let handlerError: unknown = null;
  let result: unknown;
  try {
    result = await dispatch(store, job, heartbeat.signal);
  } catch (err) {
    handlerError = err;
  } finally {
    // Stop renewing before writing the outcome, and wait for any
    // in-flight heartbeat so it can't race the complete()/fail() write.
    await heartbeat.stop();
  }

  if (heartbeat.signal.aborted) {
    console.log(`job ${jobId}: lease lost mid-run, abandoning (another worker owns it now)`);
    return;
  }

  try {
    if (handlerError === null) {
      await store.complete(jobId, workerId, capResult(result));
      if (STRESS_TEST_LOG) await logProcessed(pool, jobId, workerId);
      console.log(`completed job ${jobId}`);
    } else {
      // Retryable unless the handler explicitly said otherwise. fail()
      // owns the rest of the policy: backoff while attempts remain,
      // dead-letter when they're spent or the error is terminal.
      // A RetryAfterError (e.g. HTTP 429 with Retry-After) also says how
      // long to wait at least.
      const retryable = !(handlerError instanceof TerminalError);
      const message = handlerError instanceof Error ? handlerError.message : String(handlerError);
      const retryAfterMs = handlerError instanceof RetryAfterError ? handlerError.retryAfterMs : undefined;
      const outcome = await store.fail(jobId, workerId, message, retryable, { retryAfterMs });
      const next = outcome.outcome === "retry" ? `retry in ${(outcome.delayMs / 1000).toFixed(1)}s` : "dead-lettered";
      console.log(`job ${jobId} failed (${retryable ? "retryable" : "terminal"}, ${next}): ${message}`);
    }
  } catch (err) {
    // The lease can still lapse between the last heartbeat and this
    // write (e.g. a long GC pause). The store refuses the write;
    // that's invariant 3 doing its job, not an error in this worker.
    if (err instanceof LeaseLostError) {
      console.log(`job ${jobId}: lease lost before outcome was recorded, discarding result`);
      return;
    }
    throw err;
  }
}

// Renews the lease every HEARTBEAT_INTERVAL_MS. Aborts `signal` the
// moment the store says we no longer own the job, so the handler can
// stop early.
//
// Transient heartbeat errors (DB blip) are logged and retried on the
// next tick rather than treated as lease loss: the lease is still valid
// until it actually expires, and the interval leaves room for misses.
function startHeartbeat(store: Store, jobId: string, workerId: string) {
  const ctrl = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let inFlight: Promise<void> = Promise.resolve();
  let stopped = false;

  const tick = () => {
    inFlight = store
      .heartbeat(jobId, workerId, LEASE_DURATION_MS)
      .catch((err) => {
        if (err instanceof LeaseLostError) {
          ctrl.abort(err);
        } else {
          console.error(`job ${jobId}: heartbeat error (will retry):`, err);
        }
      })
      .finally(() => {
        if (!stopped && !ctrl.signal.aborted) timer = setTimeout(tick, HEARTBEAT_INTERVAL_MS);
      });
  };
  timer = setTimeout(tick, HEARTBEAT_INTERVAL_MS);

  return {
    signal: ctrl.signal,
    stop: async () => {
      stopped = true;
      clearTimeout(timer);
      await inFlight;
    },
  };
}

// Looks up and runs whatever executes this job's type:
//   1. a code handler registered in this process (always wins, so a
//      job_types row can never silently replace deployed code);
//   2. otherwise the type's row in job_types, run by the executor for
//      its kind (http, email, script, sql, fanout).
// Neither: terminal. Retrying can't make a handler appear, and burning
// the retry budget on backoff would only delay the dead-letter.
//
// The type's timeout_ms (if it has a row) bounds the run: the handler's
// signal aborts (fetch stops, scripts are killed, queries are cancelled
// by statement_timeout) and the worker stops waiting, reporting a
// retryable "timed out". The lease signal keeps its own meaning: only
// lease loss makes runClaimedJob abandon the job without writing.
async function dispatch(store: Store, job: Job, leaseSignal: AbortSignal): Promise<unknown> {
  const handler = registry.get(job.jobType);
  const def = await jobTypes.get(job.jobType);
  if (!handler && (!def || def.kind === "code")) {
    throw new TerminalError(`no handler registered for job type '${job.jobType}'`);
  }

  const timeout = new AbortController();
  const signal = AbortSignal.any([leaseSignal, timeout.signal]);
  const ctx: HandlerContext = {
    jobId: job.id,
    attempt: job.attempts,
    maxAttempts: job.maxAttempts,
    signal,
    once: (effectName, apply) => store.runEffectOnce(job.id, effectName, apply),
    effectKey: (effectName) => `${job.id}:${effectName}`,
  };

  console.log(
    `processing ${job.jobType}${handler ? "" : ` (${def!.kind})`} with payload ${JSON.stringify(job.payload)}`
  );
  const running = handler ? handler(job.payload, ctx) : runJobType(def!, job, ctx, executorDeps(store));
  if (!def) return running;

  let timer: ReturnType<typeof setTimeout> | undefined;
  const timedOut = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      const err = new Error(`timed out after ${def.timeoutMs}ms (job type timeout)`);
      timeout.abort(err);
      reject(err);
    }, def.timeoutMs);
  });
  running.catch(() => {}); // if the timeout wins, the run's own rejection is expected noise
  try {
    return await Promise.race([running, timedOut]);
  } finally {
    clearTimeout(timer);
  }
}

function executorDeps(store: Store): ExecutorDeps {
  return {
    jobTypeExists: async (name) => registry.get(name) !== undefined || (await store.getJobType(name)) !== null,
  };
}

// Job type definitions, cached briefly: every job needs its type's row,
// and a DB round trip per job for data that changes rarely is waste.
// An edit therefore reaches workers within JOB_TYPE_CACHE_MS. Jobs read
// their type when they RUN, not when they were enqueued, so an edit
// applies to every job that hasn't run yet.
const JOB_TYPE_CACHE_MS = envInt("JOB_TYPE_CACHE_MS", 5_000, 0);
const jobTypes = (() => {
  const cache = new Map<string, { def: JobTypeDef | null; at: number }>();
  let store: Store;
  return {
    init(s: Store) {
      store = s;
    },
    async get(name: string): Promise<JobTypeDef | null> {
      const hit = cache.get(name);
      if (hit && Date.now() - hit.at < JOB_TYPE_CACHE_MS) return hit.def;
      const def = await store.getJobType(name);
      cache.set(name, { def, at: Date.now() });
      return def;
    },
  };
})();

// jobs.result is for a summary, not bulk data: executors already cap
// bodies and output at 64 KB, and this caps whatever a code handler
// returns. Postgres jsonb also refuses the \u0000 escape, which binary
// script output can contain.
const RESULT_LIMIT = 256 * 1024;
function capResult(value: unknown): unknown {
  if (value === undefined) return undefined;
  let json: string | undefined;
  try {
    json = JSON.stringify(value);
  } catch (err) {
    return { unserializable: true, error: (err as Error).message };
  }
  if (json === undefined) return undefined;
  json = json.replace(/(?<!\\)\\u0000/g, "");
  if (json.length > RESULT_LIMIT) {
    return { truncated: true, bytes: json.length, preview: json.slice(0, 4096) };
  }
  return JSON.parse(json);
}

function envInt(name: string, fallback: number, min: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min) {
    console.error(`${name} must be an integer >= ${min}, got "${raw}"`);
    process.exit(1);
  }
  return n;
}

main().catch((err) => {
  console.error("worker crashed:", err);
  process.exit(1);
});
