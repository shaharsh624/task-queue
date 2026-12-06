import { Pool } from "pg";
import { DB_URL, killAll, startProcess } from "./harness";

// Spawns N worker processes as real, separate OS processes: the
// parallelism needed to test SKIP LOCKED under real contention (a single
// Node process is single-threaded and can't create it on its own).
//
// Usage:
//   npx ts-node src/test/spawnWorkers.ts 5
//
// Runs N workers until the jobs table has no pending or claimed jobs,
// then kills them all and exits.
//
// Workers are started through harness.startProcess: plain `node`, no
// npx, no shell. The previous version used `spawn("npx", ..., { shell:
// true })`, so child.kill() on Windows killed only the cmd.exe wrapper;
// the actual node workers were orphaned, kept polling the queue forever,
// and held this script's stdout open so it never exited.

const POLL_CHECK_INTERVAL_MS = 1000;
const MAX_WAIT_MS = 60_000; // safety timeout so this never hangs forever

async function main() {
  const workerCount = parseInt(process.argv[2] ?? "5", 10);
  const pool = new Pool({ connectionString: DB_URL });

  console.log(`spawning ${workerCount} worker processes...`);
  for (let i = 0; i < workerCount; i++) {
    startProcess(`worker ${i + 1}`, "src/worker.ts", {
      STRESS_TEST_LOG: "1",
      POLL_INTERVAL_MS: "200",
      PROCESS_TIME_MS: "100",
    });
  }
  console.log(`${workerCount} workers running. Waiting for queue to drain...`);

  const start = Date.now();
  // Poll the DB ourselves to know when to stop: the workers don't know
  // "the test is over", they just loop forever like real workers would.
  // eslint-disable-next-line no-constant-condition
  while (true) {
    await sleep(POLL_CHECK_INTERVAL_MS);

    const { rows } = await pool.query(
      `SELECT count(*)::int AS n FROM jobs WHERE status IN ('pending', 'claimed')`
    );
    if (rows[0].n === 0) {
      console.log("queue drained.");
      break;
    }
    if (Date.now() - start > MAX_WAIT_MS) {
      console.log(`max wait exceeded, stopping anyway (${rows[0].n} jobs remain).`);
      process.exitCode = 1;
      break;
    }
  }

  await pool.end();
  console.log("done. Run `npx ts-node src/test/checkDoubleClaims.ts` to verify results.");
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

main()
  .catch((err) => {
    console.error("spawnWorkers failed:", err);
    process.exitCode = 1;
  })
  // Runs on every exit path (drained, timed out, crashed): kill the real
  // worker processes so none survive this script.
  .finally(async () => {
    console.log("stopping workers...");
    await killAll();
  });
