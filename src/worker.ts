import { Pool } from "pg";
import { PostgresStore } from "./store/postgresStore";

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

const LEASE_DURATION_MS = 30_000;
const POLL_INTERVAL_MS = 1_000;

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);

  const workerId = `worker-${process.pid}`;
  console.log(`starting worker ${workerId}`);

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
  // eslint-disable-next-line no-constant-condition
  while (true) {
    try {
      const job = await store.claim(workerId, LEASE_DURATION_MS);

      if (job === null) {
        // Nothing to do right now — normal "queue empty" case.
        await sleep(POLL_INTERVAL_MS);
        continue;
      }

      console.log(
        `\nclaimed job ${job.id} (type=${job.jobType}, attempt=${job.attempts}/${job.maxAttempts})`
      );

      try {
        await processJob(job.jobType, job.payload);
        await store.complete(job.id, workerId, { ok: true });
        console.log(`completed job ${job.id}`);
      } catch (jobErr) {
        const message = jobErr instanceof Error ? jobErr.message : String(jobErr);
        console.log(`job ${job.id} failed: ${message}`);
        await store.fail(job.id, workerId, message, /* retryable */ true);
      }
    } catch (loopErr) {
      // Errors from claim() itself (e.g. DB connection blip) — log and
      // keep the loop alive rather than crashing the whole worker.
      console.error("claim error:", loopErr);
      await sleep(POLL_INTERVAL_MS);
    }
  }
}

// Stand-in for real job handler dispatch. Throwing here simulates a
// failed job — useful for manually testing the retry/dead-letter path
// before a real handler registry exists.
async function processJob(jobType: string, payload: unknown): Promise<void> {
  console.log(`processing ${jobType} with payload ${JSON.stringify(payload)}`);
  await sleep(500); // simulate work
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

main().catch((err) => {
  console.error("worker crashed:", err);
  process.exit(1);
});
