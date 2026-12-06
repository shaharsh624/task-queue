import { ChildProcess, spawn } from "child_process";
import path from "path";
import { Pool } from "pg";
import { Job } from "../job/types";
import { PostgresStore } from "../store/postgresStore";

// Phase 3 proof: crash recovery via leases + reaper, and heartbeats
// keeping slow-but-alive workers from being reaped.
//
// Scenario A, kill -9 mid-job:
//   1. Worker A claims a job and is SIGKILLed while processing it.
//   2. CONTROL: with no reaper running, the job must stay stuck as
//      claimed-by-A even after the lease has expired, and worker B must
//      not touch it. Proves the recovery below is the reaper's doing.
//   3. Start the reaper. Worker B must finish the job: succeeded,
//      attempts = 2, claimed_by = B, last_error = lease expired.
//
// Scenario B, slow but alive:
//   A job takes 3.5x the lease while the reaper sweeps every 500ms. It
//   must finish with attempts = 1. Without heartbeats the reaper would
//   requeue it mid-run and it would execute twice (attempts = 2).
//
// Run with NO other workers or reapers running, and an empty queue.
//
// Usage:
//   npx ts-node src/test/faultTolerance.ts

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

const ROOT = path.resolve(__dirname, "../..");
const children = new Set<ChildProcess>();
let failures = 0;

function check(name: string, cond: boolean, detail?: unknown) {
  if (cond) console.log(`  ok   ${name}`);
  else {
    failures++;
    console.log(`  FAIL ${name}`, detail === undefined ? "" : JSON.stringify(detail));
  }
}

// Spawns node directly (no npx, no shell) so child.pid IS the worker's
// pid, the worker id is predictable (`worker-<pid>`), and SIGKILL hits
// the real process. On Windows, SIGKILL maps to TerminateProcess: no
// cleanup, no finally blocks, same as kill -9.
function startProcess(label: string, script: string, env: Record<string, string>): ChildProcess {
  const child = spawn(process.execPath, ["-r", "ts-node/register", script], {
    cwd: ROOT,
    env: { ...process.env, TS_NODE_TRANSPILE_ONLY: "true", ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  children.add(child);
  child.on("exit", () => children.delete(child));
  const prefix = (chunk: Buffer) =>
    chunk
      .toString()
      .split(/\r?\n/)
      .filter(Boolean)
      .forEach((line) => console.log(`        [${label}] ${line}`));
  child.stdout!.on("data", prefix);
  child.stderr!.on("data", prefix);
  return child;
}

function kill(child: ChildProcess): Promise<void> {
  return new Promise((resolve) => {
    if (child.exitCode !== null || child.signalCode !== null) return resolve();
    child.once("exit", () => resolve());
    child.kill("SIGKILL");
  });
}

async function waitFor(
  store: PostgresStore,
  jobId: string,
  pred: (j: Job) => boolean,
  timeoutMs: number
): Promise<Job | null> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const job = await store.getById(jobId);
    if (job && pred(job)) return job;
    await sleep(100);
  }
  return null;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);

  const { rows } = await pool.query(
    `SELECT count(*)::int AS n FROM jobs WHERE status IN ('pending', 'claimed')`
  );
  if (rows[0].n > 0) {
    console.error(
      `refusing to run: ${rows[0].n} pending/claimed job(s) already in the queue would compete with the test jobs`
    );
    process.exit(1);
  }

  const tag = `fault-${Date.now()}`;

  // ---------------------------------------------------------------- A
  console.log("scenario A: kill -9 a worker mid-job");
  const LEASE_A = 3_000;
  const jobA = await store.enqueue({ jobType: `${tag}.kill`, payload: { scenario: "A" } });

  const workerA = startProcess("worker A", "src/worker.ts", {
    LEASE_DURATION_MS: String(LEASE_A),
    PROCESS_TIME_MS: "600000", // effectively forever: it will be killed first
    POLL_INTERVAL_MS: "200",
  });
  const idA = `worker-${workerA.pid}`;

  const claimedByA = await waitFor(store, jobA.id, (j) => j.status === "claimed", 30_000);
  check("worker A claims the job", claimedByA?.claimedBy === idA, claimedByA);

  // Let A heartbeat at least once so we're killing a healthy, mid-run worker.
  await sleep(LEASE_A / 3 + 500);
  await kill(workerA);
  console.log(`        killed ${idA} with SIGKILL`);

  const workerB = startProcess("worker B", "src/worker.ts", {
    LEASE_DURATION_MS: String(LEASE_A),
    PROCESS_TIME_MS: "300",
    POLL_INTERVAL_MS: "200",
  });
  const idB = `worker-${workerB.pid}`;

  // CONTROL: wait well past lease expiry with no reaper running.
  await sleep(LEASE_A + 3_000);
  const stuck = await store.getById(jobA.id);
  check(
    "control: without a reaper, the expired job stays claimed by the dead worker",
    stuck?.status === "claimed" && stuck.claimedBy === idA && stuck.attempts === 1,
    stuck
  );
  check(
    "control: the dead worker's lease really has expired",
    stuck?.leaseExpiresAt != null && new Date(stuck.leaseExpiresAt).getTime() < Date.now(),
    stuck?.leaseExpiresAt
  );

  const reaper = startProcess("reaper", "src/reaper.ts", { REAPER_INTERVAL_MS: "500" });

  const recovered = await waitFor(store, jobA.id, (j) => j.status === "succeeded", 30_000);
  check("after the reaper runs, the job succeeds", recovered !== null, await store.getById(jobA.id));
  check("attempts = 2 (one dead run + one good run)", recovered?.attempts === 2, recovered?.attempts);
  check("finished by worker B, not the dead worker A", recovered?.claimedBy === idB, recovered?.claimedBy);
  check(
    "last_error records the lease expiry (not a handler failure)",
    recovered?.lastError?.startsWith("lease expired") === true,
    recovered?.lastError
  );

  await kill(workerB);

  // ---------------------------------------------------------------- B
  console.log("scenario B: slow-but-alive worker is NOT reaped (heartbeat)");
  const LEASE_B = 2_000;
  const PROCESS_B = 7_000;
  const jobB = await store.enqueue({ jobType: `${tag}.slow`, payload: { scenario: "B" } });

  const workerC = startProcess("worker C", "src/worker.ts", {
    LEASE_DURATION_MS: String(LEASE_B),
    PROCESS_TIME_MS: String(PROCESS_B),
    POLL_INTERVAL_MS: "200",
  });
  const idC = `worker-${workerC.pid}`;

  const slowDone = await waitFor(store, jobB.id, (j) => j.status === "succeeded", 40_000);
  check(`job running ${PROCESS_B / LEASE_B}x its lease still succeeds`, slowDone !== null, await store.getById(jobB.id));
  check("attempts = 1 (never reaped, never re-run)", slowDone?.attempts === 1, slowDone?.attempts);
  check("finished by the original worker", slowDone?.claimedBy === idC, slowDone?.claimedBy);
  check("no lease-expiry error recorded", slowDone?.lastError === null, slowDone?.lastError);

  await kill(workerC);
  await kill(reaper);
  await pool.end();

  console.log(failures === 0 ? "\n✅ PASS — Phase 3 fault tolerance verified." : `\n❌ FAIL — ${failures} check(s) failed.`);
  process.exitCode = failures === 0 ? 0 : 1;
}

// Never leave workers or a reaper running behind us, pass or fail.
async function cleanup() {
  await Promise.all([...children].map(kill));
}

main()
  .catch((err) => {
    console.error("fault test crashed:", err);
    process.exitCode = 1;
  })
  .finally(cleanup);
