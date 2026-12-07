import { ChildProcess, spawn } from "child_process";
import path from "path";
import { Pool } from "pg";
import { Job } from "../job/types";
import { PostgresStore } from "../store/postgresStore";

// Shared plumbing for the multi-process tests (faultTolerance,
// retryPolicy). Test-only; core code never imports this.

export const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

const ROOT = path.resolve(__dirname, "../..");
const children = new Set<ChildProcess>();

export function createChecker() {
  let failures = 0;
  return {
    check(name: string, cond: boolean, detail?: unknown) {
      if (cond) console.log(`  ok   ${name}`);
      else {
        failures++;
        console.log(`  FAIL ${name}`, detail === undefined ? "" : JSON.stringify(detail));
      }
    },
    get failures() {
      return failures;
    },
  };
}

// Spawns node directly (no npx, no shell) so child.pid IS the worker's
// pid, the worker id is predictable (`worker-<pid>`), and SIGKILL hits
// the real process. On Windows, SIGKILL maps to TerminateProcess: no
// cleanup, no finally blocks, same as kill -9.
//
// `preload` modules run before the script via `node -r`; that's how
// test-only job handlers get registered without core code importing them.
export function startProcess(
  label: string,
  script: string,
  env: Record<string, string>,
  preload: string[] = [],
  opts: { quiet?: boolean } = {} // quiet: drop stdout (per-job logs), keep stderr
): ChildProcess {
  const args = ["-r", "ts-node/register", ...preload.flatMap((p) => ["-r", p]), script];
  const child = spawn(process.execPath, args, {
    cwd: ROOT,
    env: { ...process.env, TS_NODE_TRANSPILE_ONLY: "true", ...env },
    stdio: ["ignore", opts.quiet ? "ignore" : "pipe", "pipe"],
  });
  children.add(child);
  child.on("exit", () => children.delete(child));
  const prefix = (chunk: Buffer) =>
    chunk
      .toString()
      .split(/\r?\n/)
      .filter(Boolean)
      .forEach((line) => console.log(`        [${label}] ${line}`));
  child.stdout?.on("data", prefix);
  child.stderr!.on("data", prefix);
  return child;
}

export function kill(child: ChildProcess): Promise<void> {
  return new Promise((resolve) => {
    if (child.exitCode !== null || child.signalCode !== null) return resolve();
    child.once("exit", () => resolve());
    child.kill("SIGKILL");
  });
}

// Never leave workers or a reaper running behind a test, pass or fail.
export async function killAll(): Promise<void> {
  await Promise.all([...children].map(kill));
}

export async function waitFor(
  store: PostgresStore,
  jobId: string,
  pred: (j: Job) => boolean,
  timeoutMs: number
): Promise<Job | null> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const job = await store.getById(jobId);
    if (job && pred(job)) return job;
    await new Promise((r) => setTimeout(r, 100));
  }
  return null;
}

// These tests reason about exactly which jobs exist; leftover pending or
// claimed work would be claimed by the test's workers and skew results.
export async function requireEmptyQueue(pool: Pool): Promise<void> {
  const { rows } = await pool.query(
    `SELECT count(*)::int AS n FROM jobs WHERE status IN ('pending', 'claimed')`
  );
  if (rows[0].n > 0) {
    console.error(
      `refusing to run: ${rows[0].n} pending/claimed job(s) already in the queue would compete with the test jobs`
    );
    process.exit(1);
  }
}

// Keeps one worker alive at all times, restarting it whenever it dies
// (like a k8s Deployment would). `deaths` counts how many times it had
// to restart one, which is how tests count crashes.
export function superviseWorker(label: string, env: Record<string, string>, preload: string[] = []) {
  let deaths = 0;
  let running = true;
  let current: ChildProcess;
  const start = () => {
    current = startProcess(`${label} gen ${deaths + 1}`, "src/worker.ts", env, preload);
    current.once("exit", () => {
      if (!running) return;
      deaths++;
      start();
    });
  };
  start();
  return {
    get deaths() {
      return deaths;
    },
    // Kill the current worker like a crash would (it gets restarted).
    async killCurrent() {
      await kill(current);
    },
    async stop() {
      running = false;
      await kill(current);
    },
  };
}
