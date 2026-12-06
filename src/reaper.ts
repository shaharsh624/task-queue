import { Pool } from "pg";
import { PostgresStore } from "./store/postgresStore";

// The reaper: the only thing that turns "a worker went silent" into
// "the job runs again". Every REAPER_INTERVAL_MS it moves claimed jobs
// whose lease has lapsed back to pending, or to dead_letter if that was
// their last permitted attempt (poison-job protection).
//
// It does not know or care WHY a lease lapsed (crashed process, kill -9,
// network partition, a worker frozen in a GC pause). From the queue's
// point of view these are indistinguishable, and treating them all as
// "requeue" is what makes delivery at-least-once. A frozen worker that
// wakes up later is shut out by the ownership check in complete()/fail().
//
// Safe to run several copies: requeueExpiredLeases() is one UPDATE, so
// two reapers racing on the same row serialize on its row lock, and the
// loser re-checks `status = 'claimed'`, finds 'pending', and skips it.
//
// Usage:
//   npx ts-node src/reaper.ts
//
// Env: DATABASE_URL, REAPER_INTERVAL_MS (5000).

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

const REAPER_INTERVAL_MS = (() => {
  const raw = process.env.REAPER_INTERVAL_MS;
  if (raw === undefined || raw === "") return 5_000;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 100) {
    console.error(`REAPER_INTERVAL_MS must be an integer >= 100, got "${raw}"`);
    process.exit(1);
  }
  return n;
})();

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  console.log(`reaper started (interval=${REAPER_INTERVAL_MS}ms)`);

  let stopping = false;
  const shutdown = () => {
    stopping = true;
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);

  // Worst-case recovery time for a dead worker's job is
  // LEASE_DURATION_MS + REAPER_INTERVAL_MS (+ the next worker's poll).
  while (!stopping) {
    try {
      const { requeued, deadLettered } = await store.requeueExpiredLeases();
      if (requeued > 0) {
        console.log(`requeued ${requeued} job(s) with expired leases`);
      }
      if (deadLettered > 0) {
        // Each of these took a worker down (or outran its lease) on
        // every permitted attempt. Worth an alert in a real deployment.
        console.log(`dead-lettered ${deadLettered} job(s): lease expired on final attempt (possible poison job)`);
      }
    } catch (err) {
      // A failed sweep is harmless: nothing changed, and the next sweep
      // will find the same expired rows. Keep running.
      console.error("reaper sweep failed:", err);
    }
    await new Promise((r) => setTimeout(r, REAPER_INTERVAL_MS));
  }

  await pool.end();
  console.log("reaper stopped");
}

main().catch((err) => {
  console.error("reaper crashed:", err);
  process.exit(1);
});
