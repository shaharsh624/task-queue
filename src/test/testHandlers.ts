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
