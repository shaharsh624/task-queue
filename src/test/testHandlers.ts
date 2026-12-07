import { registry, TerminalError } from "../handlers";
import { sleep } from "../util/sleep";

// Test-only job handlers, registered into the worker's registry when a
// test starts the worker with:
//   node -r ts-node/register -r ./src/test/testHandlers.ts src/worker.ts
// Core code never imports this file.

// Optional payload.holdMs: stay "claimed" that long before failing, so
// a test polling the row can observe every claim (an instant failure
// claims and releases between two polls, and fail() clears claimed_at).
const hold = (payload: unknown, signal: AbortSignal) =>
  sleep((payload as { holdMs?: number })?.holdMs ?? 0, signal);

// Always fails with an ordinary error: should retry with backoff until
// max_attempts, then dead-letter.
registry.register("test.fail-retryable", async (payload, ctx) => {
  await hold(payload, ctx.signal);
  throw new Error(`simulated transient failure on attempt ${ctx.attempt}`);
});

// Fails with TerminalError: should dead-letter on the first attempt.
registry.register("test.fail-terminal", async () => {
  throw new TerminalError("simulated terminal failure: payload rejected");
});

// Fails until attempt `succeedOnAttempt`, then succeeds: proves retries
// actually recover work, not just that they eventually give up.
registry.register("test.flaky", async (payload, ctx) => {
  const succeedOnAttempt = (payload as { succeedOnAttempt?: number })?.succeedOnAttempt ?? 2;
  await hold(payload, ctx.signal);
  if (ctx.attempt < succeedOnAttempt) {
    throw new Error(`simulated flaky failure on attempt ${ctx.attempt}/${succeedOnAttempt}`);
  }
});

// A poison job: hard-kills the worker process running it (think OOM or
// a native crash). No fail() call is ever made; only lease expiry and
// the reaper can notice.
registry.register("test.crash", async () => {
  process.kill(process.pid, "SIGKILL");
  await new Promise(() => {}); // never resumes
});

// ---- Phase 5: effects ledger ----

interface CreditPayload {
  account: string;
  amount: number;
  crashOnAttempt?: number; // SIGKILL self AFTER the effect commits, BEFORE complete()
}

const credit = (effectName: (attempt: number) => string) =>
  async (payload: unknown, ctx: import("../handlers").HandlerContext) => {
    const { account, amount, crashOnAttempt } = payload as CreditPayload;
    const { replayed } = await ctx.once(effectName(ctx.attempt), async (tx) => {
      // The non-idempotent effect: applied twice, this double-pays.
      await tx.query(`UPDATE demo_accounts SET balance = balance + $1 WHERE id = $2`, [amount, account]);
      return { credited: amount };
    });
    console.log(`credit ${amount} -> ${account}: ${replayed ? "already applied, skipped" : "applied"} (attempt ${ctx.attempt})`);
    // The worst moment to die: the effect is committed, but complete()
    // never runs, so the job WILL be delivered again.
    if (ctx.attempt === crashOnAttempt) process.kill(process.pid, "SIGKILL");
  };

// Correct: the effect name is stable across deliveries.
registry.register("test.credit", credit(() => "credit"));

// Control: a fresh name per delivery (as if keyed on attempt, a timestamp
// or a random id). The ledger can't recognise the duplicate, so this
// double-credits. Proves the test can fail, and that the KEY is the contract.
registry.register("test.credit-naive", credit((attempt) => `credit-attempt-${attempt}`));

// ---- Phase 9: results ----

// Returns a value: the worker must store it as the job's result.
registry.register("test.returns", async (payload, ctx) => ({ echo: payload, attempt: ctx.attempt }));

// ---- Phase 8: partitioning ----

// Independent witness for "one at a time per key". While it runs, the
// probe holds a session advisory lock named after payload.key on its OWN
// connection (not through the queue). If the lock is already held, two
// jobs of the same key are executing at once: it dead-letters with an
// OVERLAP error the test looks for. A SIGKILLed worker's connection
// dies with it, which releases the lock, so crashes can't fake a hit.
let probePool: import("pg").Pool | null = null;
const PROBE_LOCK_NAMESPACE = 0x7452;

registry.register("test.partition-probe", async (payload, ctx) => {
  const { key, holdMs = 20, failUntilAttempt = 0 } = payload as {
    key: string | null;
    holdMs?: number;
    failUntilAttempt?: number;
  };
  if (!probePool) {
    const { Pool } = await import("pg");
    probePool = new Pool({
      connectionString: process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue",
      max: 2,
    });
  }
  const client = key ? await probePool.connect() : null;
  try {
    if (client) {
      const { rows } = await client.query(`SELECT pg_try_advisory_lock($1, hashtext($2)) AS ok`, [PROBE_LOCK_NAMESPACE, key]);
      if (!rows[0].ok) throw new TerminalError(`OVERLAP: another job of partition ${key} is running`);
    }
    await sleep(holdMs, ctx.signal);
    if (ctx.attempt < failUntilAttempt) throw new Error(`simulated failure on attempt ${ctx.attempt}`);
  } finally {
    if (client) {
      await client.query(`SELECT pg_advisory_unlock_all()`).catch(() => {});
      client.release();
    }
  }
});
