import { ChildProcess } from "child_process";
import { Pool } from "pg";
import { Job } from "../job/types";
import { PostgresStore } from "../store/postgresStore";
import { createChecker, DB_URL, kill, killAll, requireEmptyQueue, startProcess, waitFor } from "./harness";

// Phase 4 proof: the retry / backoff / dead-letter policy, end to end
// through real worker processes.
//
// Part 1 (2 workers + reaper, all job kinds at once):
//   - example.job            -> succeeded, attempts = 1
//   - unregistered type      -> dead_letter, attempts = 1 (no handler)
//   - test.fail-terminal     -> dead_letter, attempts = 1 (TerminalError)
//   - test.flaky (ok on 3)   -> succeeded, attempts = 3
//   - test.fail-retryable    -> dead_letter, attempts = max_attempts = 3
//   For both retrying jobs, every backoff fail() chose must be in
//   [2s * 2^attempt, 1.2x that], and no retry may be claimed before its
//   run_at.
//
// Part 2 (poison job): test.crash kills whichever worker runs it. A
//   supervisor restarts workers, like k8s would. The reaper must
//   dead-letter it once its last attempt's lease expires, after exactly
//   max_attempts worker deaths, and it must never be claimed again.
//   Before the Phase 4 reaper fix this looped forever.
//
// Run with NO other workers or reapers running, and an empty queue.
//
// Usage:
//   npx ts-node src/test/retryPolicy.ts

const checker = createChecker();
const { check } = checker;
const TEST_HANDLERS = ["./src/test/testHandlers.ts"];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Mirrors backoffWithJitter() in postgresStore.ts: base 2s * 2^attempts,
// plus up to 20% jitter. Duplicated on purpose: the test states the
// policy independently instead of importing the code under test.
const expectedBackoff = (attempt: number) => ({ min: 2000 * 2 ** attempt, max: 2000 * 2 ** attempt * 1.2 });

interface RetryTrace {
  backoffMs: Map<number, number>; // attempt that failed -> delay fail() chose
  runAt: Map<number, Date>; // attempt that failed -> earliest allowed retry
  claimedAt: Map<number, Date>; // attempt -> when it was claimed
}

// Polls a job every 100ms and records what each attempt looked like.
// A backoff window is at least 4s, so 100ms polling can't miss one.
function traceRetries(store: PostgresStore, jobId: string, stop: () => boolean): Promise<RetryTrace> {
  const trace: RetryTrace = { backoffMs: new Map(), runAt: new Map(), claimedAt: new Map() };
  return (async () => {
    while (!stop()) {
      const j = await store.getById(jobId);
      if (j) recordSample(trace, j);
      await sleep(100);
    }
    return trace;
  })();
}

function recordSample(trace: RetryTrace, j: Job) {
  if (j.claimedAt && !trace.claimedAt.has(j.attempts)) trace.claimedAt.set(j.attempts, j.claimedAt);
  // fail()'s retry branch sets run_at = now() + backoff and
  // updated_at = now() in one statement, so their difference is
  // exactly the backoff it chose.
  if (j.status === "pending" && j.attempts > 0 && !trace.backoffMs.has(j.attempts)) {
    trace.backoffMs.set(j.attempts, j.runAt.getTime() - j.updatedAt.getTime());
    trace.runAt.set(j.attempts, j.runAt);
  }
}

function checkBackoff(name: string, trace: RetryTrace, failedAttempts: number[]) {
  for (const a of failedAttempts) {
    const got = trace.backoffMs.get(a);
    const { min, max } = expectedBackoff(a);
    check(
      `${name}: backoff after attempt ${a} is ${min / 1000}s..${max / 1000}s`,
      got !== undefined && got >= min && got <= max,
      { got }
    );
    const runAt = trace.runAt.get(a);
    const nextClaim = trace.claimedAt.get(a + 1);
    check(
      `${name}: attempt ${a + 1} was not claimed before its run_at`,
      runAt !== undefined && nextClaim !== undefined && nextClaim.getTime() >= runAt.getTime(),
      { runAt, nextClaim }
    );
  }
}

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  await requireEmptyQueue(pool);
  const tag = `retry-${Date.now()}`;

  const reaper = startProcess("reaper", "src/reaper.ts", { REAPER_INTERVAL_MS: "300" });

  // ---------------------------------------------------------------- 1
  console.log("part 1: success, unknown type, terminal, flaky, retry exhaustion");
  const workerEnv = { LEASE_DURATION_MS: "5000", POLL_INTERVAL_MS: "100", PROCESS_TIME_MS: "50" };
  const w1 = startProcess("worker 1", "src/worker.ts", workerEnv, TEST_HANDLERS);
  const w2 = startProcess("worker 2", "src/worker.ts", workerEnv, TEST_HANDLERS);

  const ok = await store.enqueue({ jobType: "example.job", payload: { tag } });
  const unknown = await store.enqueue({ jobType: "test.no-such-handler", payload: { tag } });
  const terminal = await store.enqueue({ jobType: "test.fail-terminal", payload: { tag }, maxAttempts: 5 });
  const flaky = await store.enqueue({ jobType: "test.flaky", payload: { tag, succeedOnAttempt: 3, holdMs: 400 }, maxAttempts: 5 });
  const exhaust = await store.enqueue({ jobType: "test.fail-retryable", payload: { tag, holdMs: 400 }, maxAttempts: 3 });

  let tracing = true;
  const flakyTraceP = traceRetries(store, flaky.id, () => !tracing);
  const exhaustTraceP = traceRetries(store, exhaust.id, () => !tracing);

  const isDone = (j: Job) => j.status === "succeeded" || j.status === "dead_letter";
  const [okJ, unknownJ, terminalJ, flakyJ, exhaustJ] = await Promise.all(
    [ok, unknown, terminal, flaky, exhaust].map((j) => waitFor(store, j.id, isDone, 45_000))
  );
  tracing = false;
  const [flakyTrace, exhaustTrace] = await Promise.all([flakyTraceP, exhaustTraceP]);

  check("example.job succeeds on attempt 1", okJ?.status === "succeeded" && okJ.attempts === 1, okJ);
  check(
    "unregistered job type dead-letters on attempt 1 (no retries)",
    unknownJ?.status === "dead_letter" &&
      unknownJ.attempts === 1 &&
      unknownJ.lastError?.includes("no handler registered") === true,
    unknownJ
  );
  check(
    "TerminalError dead-letters on attempt 1 despite maxAttempts = 5",
    terminalJ?.status === "dead_letter" && terminalJ.attempts === 1 && terminalJ.lastError?.includes("terminal") === true,
    terminalJ
  );
  check(
    "flaky job recovers: succeeded on attempt 3",
    flakyJ?.status === "succeeded" && flakyJ.attempts === 3,
    flakyJ
  );
  check(
    "always-failing retryable job dead-letters after exactly maxAttempts = 3",
    exhaustJ?.status === "dead_letter" &&
      exhaustJ.attempts === 3 &&
      exhaustJ.lastError?.includes("attempt 3") === true,
    exhaustJ
  );
  checkBackoff("flaky", flakyTrace, [1, 2]);
  checkBackoff("exhausted", exhaustTrace, [1, 2]);
  check(
    "exhausted job was never retried after its last attempt",
    !exhaustTrace.backoffMs.has(3),
    [...exhaustTrace.backoffMs.keys()]
  );

  await Promise.all([kill(w1), kill(w2)]);

  // ---------------------------------------------------------------- 2
  console.log("part 2: poison job that crashes every worker");
  const LEASE = 1500;
  const MAX = 3;
  let deaths = 0;
  let supervising = true;
  let current: ChildProcess | null = null;

  // Keeps one worker alive at all times, restarting it whenever it dies.
  const startSupervised = () => {
    const n = deaths + 1;
    current = startProcess(`worker gen ${n}`, "src/worker.ts", {
      LEASE_DURATION_MS: String(LEASE),
      POLL_INTERVAL_MS: "100",
    }, TEST_HANDLERS);
    current.once("exit", () => {
      if (!supervising) return;
      deaths++;
      startSupervised();
    });
  };
  startSupervised();

  const poison = await store.enqueue({ jobType: "test.crash", payload: { tag }, maxAttempts: MAX });
  const poisonJ = await waitFor(store, poison.id, (j) => j.status === "dead_letter", 60_000);

  check(
    `poison job is dead-lettered after its final (${MAX}/${MAX}) lease expires`,
    poisonJ?.status === "dead_letter" && poisonJ.attempts === MAX,
    poisonJ ?? (await store.getById(poison.id))
  );
  check(
    "last_error names the final-attempt lease expiry",
    poisonJ?.lastError?.startsWith(`lease expired on final attempt (${MAX}/${MAX})`) === true,
    poisonJ?.lastError
  );
  check(
    "dead-lettered row keeps the last worker that ran it (forensics)",
    poisonJ?.claimedBy?.startsWith("worker-") === true && poisonJ.leaseExpiresAt === null,
    { claimedBy: poisonJ?.claimedBy, leaseExpiresAt: poisonJ?.leaseExpiresAt }
  );
  check(`exactly ${MAX} worker deaths, one per attempt`, deaths === MAX, { deaths });

  // Give a live worker time to (wrongly) pick it up again.
  await sleep(LEASE * 2);
  const after = await store.getById(poison.id);
  check(
    "poison job is not claimed again afterwards",
    after?.status === "dead_letter" && after.attempts === MAX && deaths === MAX,
    { status: after?.status, attempts: after?.attempts, deaths }
  );

  supervising = false;
  if (current) await kill(current);
  await kill(reaper);
  await pool.end();

  const failures = checker.failures;
  console.log(failures === 0 ? "\nPASS: Phase 4 retry policy verified." : `\nFAIL: ${failures} check(s) failed.`);
  process.exitCode = failures === 0 ? 0 : 1;
}

main()
  .catch((err) => {
    console.error("retry policy test crashed:", err);
    process.exitCode = 1;
  })
  .finally(killAll);
