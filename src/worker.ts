import { Pool } from "pg";
import { registry, TerminalError } from "./handlers";
import { Job } from "./job/types";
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
  console.log(
    `starting worker ${workerId} (lease=${LEASE_DURATION_MS}ms, heartbeat=${HEARTBEAT_INTERVAL_MS}ms, ` +
      `handlers=${registry.types().join(",")})`
  );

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
  try {
    await dispatch(store, job, heartbeat.signal);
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
      await store.complete(jobId, workerId, { ok: true });
      if (STRESS_TEST_LOG) await logProcessed(pool, jobId, workerId);
      console.log(`completed job ${jobId}`);
    } else {
      // Retryable unless the handler explicitly said otherwise. fail()
      // owns the rest of the policy: backoff while attempts remain,
      // dead-letter when they're spent or the error is terminal.
      const retryable = !(handlerError instanceof TerminalError);
      const message = handlerError instanceof Error ? handlerError.message : String(handlerError);
      console.log(`job ${jobId} failed (${retryable ? "retryable" : "terminal"}): ${message}`);
      await store.fail(jobId, workerId, message, retryable);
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

// Looks up and runs the handler for this job's type. A missing handler
// is terminal: retrying can't make one appear, and burning the retry
// budget on backoff would only delay the dead-letter by minutes.
async function dispatch(store: Store, job: Job, signal: AbortSignal): Promise<void> {
  const handler = registry.get(job.jobType);
  if (!handler) {
    throw new TerminalError(`no handler registered for job type '${job.jobType}'`);
  }
  console.log(`processing ${job.jobType} with payload ${JSON.stringify(job.payload)}`);
  await handler(job.payload, {
    jobId: job.id,
    attempt: job.attempts,
    maxAttempts: job.maxAttempts,
    signal,
    once: (effectName, apply) => store.runEffectOnce(job.id, effectName, apply),
    effectKey: (effectName) => `${job.id}:${effectName}`,
  });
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
