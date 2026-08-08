import { spawn, ChildProcess } from "child_process";
import { Pool } from "pg";

// Spawns N worker processes as real, separate OS child processes — this
// is what actually creates the parallelism we need to test SKIP LOCKED
// under real contention. A single Node process cannot do this on its
// own (it's single-threaded); `child_process.spawn` is Node's way of
// starting an independent OS process, roughly analogous to Python's
// `subprocess.Popen` or shelling out in any other language.
//
// Usage:
//   npx ts-node src/test/spawnWorkers.ts 5
//
// Runs 5 worker processes until the jobs table has no more pending or
// claimed jobs, then kills them all and exits.

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

const POLL_CHECK_INTERVAL_MS = 1000;
const MAX_WAIT_MS = 60_000; // safety timeout so this never hangs forever

async function main() {
  const workerCount = parseInt(process.argv[2] ?? "5", 10);
  const pool = new Pool({ connectionString: DB_URL });

  console.log(`spawning ${workerCount} worker processes...`);

  const children: ChildProcess[] = [];

  for (let i = 0; i < workerCount; i++) {
    // `spawn("npx", ["ts-node", "src/worker.ts"], ...)` is exactly
    // equivalent to you typing `npx ts-node src/worker.ts` in a new
    // terminal — except Node starts and owns the process instead of a
    // human. `env: { ...process.env, STRESS_TEST_LOG: "1", ... }`
    // passes through your existing environment (so DATABASE_URL etc.
    // still work) plus the extra stress-test flags.
    const child = spawn("npx", ["ts-node", "src/worker.ts"], {
      env: {
        ...process.env,
        STRESS_TEST_LOG: "1",
        POLL_INTERVAL_MS: "200",
        PROCESS_TIME_MS: "100",
      },
      stdio: "inherit", // pipe the child's stdout/stderr straight to ours, so you see all workers' logs interleaved live
      shell: true, // needed on Windows for npx to resolve correctly
    });

    children.push(child);
  }

  console.log(`${workerCount} workers running. Waiting for queue to drain...`);

  const start = Date.now();

  // Poll the DB ourselves to know when to stop — the workers don't know
  // anything about "the test is over," they just loop forever polling
  // for work, exactly like real workers would in production.
  // eslint-disable-next-line no-constant-condition
  while (true) {
    await sleep(POLL_CHECK_INTERVAL_MS);

    const { rows } = await pool.query(
      `SELECT count(*) FROM jobs WHERE status IN ('pending', 'claimed')`
    );
    const remaining = parseInt(rows[0].count, 10);

    if (remaining === 0) {
      console.log("queue drained.");
      break;
    }

    if (Date.now() - start > MAX_WAIT_MS) {
      console.log("max wait exceeded, stopping anyway (some jobs may remain).");
      break;
    }
  }

  console.log("stopping workers...");
  for (const child of children) {
    child.kill();
  }

  await pool.end();
  console.log("done. Run `npx ts-node src/test/checkDoubleClaims.ts` to verify results.");
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

main().catch((err) => {
  console.error("spawnWorkers failed:", err);
  process.exit(1);
});
