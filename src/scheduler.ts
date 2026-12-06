import { Pool } from "pg";
import { PostgresStore } from "./store/postgresStore";

// The scheduler: turns due cron slots into ordinary jobs. It never runs
// a job itself. Each tick calls fireDueSchedules(), which in one
// transaction enqueues a job per due schedule and advances its
// next_run_at. Workers then claim those jobs like any other.
//
// Safe to run several copies (for availability): due schedules are
// locked with SKIP LOCKED, so two schedulers split the due set instead
// of both firing it, and each job's idempotency key
// (schedule:<id>:<slot>) would absorb a duplicate anyway.
//
// Timing: a slot fires within SCHEDULER_INTERVAL_MS of its time (plus a
// worker poll interval before it runs). If the scheduler is down, the
// missed slots of each schedule are coalesced into one job on restart.
//
// Usage:
//   npx ts-node src/scheduler.ts
//
// Env: DATABASE_URL, SCHEDULER_INTERVAL_MS (1000).

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

const SCHEDULER_INTERVAL_MS = (() => {
  const raw = process.env.SCHEDULER_INTERVAL_MS;
  if (raw === undefined || raw === "") return 1_000;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 50) {
    console.error(`SCHEDULER_INTERVAL_MS must be an integer >= 50, got "${raw}"`);
    process.exit(1);
  }
  return n;
})();

// Schedules fired per transaction. Keeps each transaction (and the row
// locks it holds) short when many schedules come due at once; a full
// batch means "probably more due", so the loop goes again immediately.
const BATCH = 100;

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  const schedulerId = `scheduler-${process.pid}`;
  console.log(`${schedulerId} started (interval=${SCHEDULER_INTERVAL_MS}ms)`);

  let stopping = false;
  process.on("SIGINT", () => (stopping = true));
  process.on("SIGTERM", () => (stopping = true));

  while (!stopping) {
    let batchWasFull = false;
    try {
      const fired = await store.fireDueSchedules(BATCH);
      for (const f of fired) {
        console.log(
          `fired '${f.scheduleName}' slot ${f.slot.toISOString()} -> job ${f.jobId}` +
            `${f.duplicate ? " (duplicate: job for this slot already existed)" : ""}; next ${f.nextRunAt.toISOString()}`
        );
      }
      batchWasFull = fired.length === BATCH;
    } catch (err) {
      // A failed tick rolled back entirely: no jobs, no advanced
      // schedules. The next tick sees the same due slots and retries.
      console.error("scheduler tick failed:", err);
    }
    if (!batchWasFull) await new Promise((r) => setTimeout(r, SCHEDULER_INTERVAL_MS));
  }

  await pool.end();
  console.log(`${schedulerId} stopped`);
}

main().catch((err) => {
  console.error("scheduler crashed:", err);
  process.exit(1);
});
