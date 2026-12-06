import { Pool } from "pg";
import { PostgresStore } from "../store/postgresStore";
import {
  createChecker,
  DB_URL,
  kill,
  killAll,
  requireEmptyQueue,
  startProcess,
  superviseWorker,
  waitFor,
} from "./harness";

// Phase 5 proof: the effects ledger makes a non-idempotent effect (a
// balance credit) happen exactly once despite at-least-once delivery.
//
// Part A, the primitive (store.runEffectOnce, in-process):
//   A1. 20 concurrent runs of the same effect -> applied once, 19
//       replays, balance credited once, every caller sees the same result.
//   A2. An effect that throws leaves no trace (no credit, no ledger
//       row); the next run applies it; the run after that replays.
//
// Part B, forced duplicate delivery (real workers + reaper):
//   B1. test.credit: the worker is SIGKILLed after the credit commits but
//       before complete(). The reaper requeues, a fresh worker re-runs the
//       handler (attempt 2). Balance must be credited ONCE.
//   B2. CONTROL, test.credit-naive: same crash, but the effect name
//       changes per attempt. Must double-credit. This proves B1 really
//       forced a second delivery, and that a stable key is what saves you.
//
// Requires migrations 0004 and 0005. Run with NO other workers or
// reapers running and an empty queue.
//
// Usage:
//   npx ts-node src/test/idempotency.ts

const checker = createChecker();
const { check } = checker;
const TEST_HANDLERS = ["./src/test/testHandlers.ts"];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  await requireEmptyQueue(pool);
  const tag = `idem-${Date.now()}`;

  const balance = async (account: string) =>
    Number((await pool.query(`SELECT balance FROM demo_accounts WHERE id = $1`, [account])).rows[0].balance);
  const ledgerRows = async (jobId: string, effectName?: string) =>
    (
      await pool.query(
        `SELECT count(*)::int AS n FROM job_effects WHERE job_id = $1 AND ($2::text IS NULL OR effect_name = $2)`,
        [jobId, effectName ?? null]
      )
    ).rows[0].n as number;
  const openAccount = async (suffix: string) => {
    const id = `${tag}-${suffix}`;
    await pool.query(`INSERT INTO demo_accounts (id) VALUES ($1)`, [id]);
    return id;
  };

  // ---------------------------------------------------------------- A
  console.log("part A: runEffectOnce under concurrency and failure");
  // Effects hang off a job row (FK). Cancel it at once so no worker
  // claims it; the ledger doesn't care about the job's status.
  const host = await store.enqueue({ jobType: "example.job", payload: { tag } });
  await store.cancel(host.id);

  const a1 = await openAccount("A1");
  const outcomes = await Promise.all(
    Array.from({ length: 20 }, () =>
      store.runEffectOnce(host.id, "credit", async (tx) => {
        await tx.query(`UPDATE demo_accounts SET balance = balance + 100 WHERE id = $1`, [a1]);
        await sleep(300); // hold the transaction open so the other 19 really overlap it
        return { credited: 100 };
      })
    )
  );
  const applied = outcomes.filter((o) => !o.replayed).length;
  check("20 concurrent runs: exactly 1 applies, 19 replay", applied === 1, { applied });
  check("balance credited exactly once (100)", (await balance(a1)) === 100, await balance(a1));
  check(
    "every caller gets the same result, first run and replays alike",
    outcomes.every((o) => JSON.stringify(o.result) === JSON.stringify({ credited: 100 })),
    outcomes.map((o) => o.result)
  );
  check("one ledger row for the effect", (await ledgerRows(host.id, "credit")) === 1);

  const a2 = await openAccount("A2");
  let threw = false;
  try {
    await store.runEffectOnce(host.id, "flaky-credit", async (tx) => {
      await tx.query(`UPDATE demo_accounts SET balance = balance + 50 WHERE id = $1`, [a2]);
      throw new Error("downstream blew up after the write");
    });
  } catch {
    threw = true;
  }
  check("a throwing effect propagates the error", threw);
  check("...and its write rolled back (balance 0)", (await balance(a2)) === 0, await balance(a2));
  check("...and left no ledger row, so it isn't marked done", (await ledgerRows(host.id, "flaky-credit")) === 0);
  const retry = await store.runEffectOnce(host.id, "flaky-credit", async (tx) => {
    await tx.query(`UPDATE demo_accounts SET balance = balance + 50 WHERE id = $1`, [a2]);
    return { credited: 50 };
  });
  const again = await store.runEffectOnce(host.id, "flaky-credit", async () => {
    throw new Error("apply() must not be called on a replay");
  });
  check("next run applies it", !retry.replayed && (await balance(a2)) === 50, { retry, balance: await balance(a2) });
  check("the run after that replays without calling apply()", again.replayed, again);

  // ---------------------------------------------------------------- B
  console.log("part B: forced duplicate delivery via crash after the effect");
  const LEASE = 1500;
  const reaper = startProcess("reaper", "src/reaper.ts", { REAPER_INTERVAL_MS: "300" });
  const supervisor = superviseWorker(
    "worker",
    { LEASE_DURATION_MS: String(LEASE), POLL_INTERVAL_MS: "100" },
    TEST_HANDLERS
  );

  const b1 = await openAccount("B1");
  const safe = await store.enqueue({
    jobType: "test.credit",
    payload: { account: b1, amount: 250, crashOnAttempt: 1 },
  });
  const safeJ = await waitFor(store, safe.id, (j) => j.status === "succeeded", 30_000);
  check("job succeeds after the crash", safeJ !== null, await store.getById(safe.id));
  check("handler really ran twice (attempts = 2, 1 worker death)", safeJ?.attempts === 2 && supervisor.deaths === 1, {
    attempts: safeJ?.attempts,
    deaths: supervisor.deaths,
  });
  check("balance credited exactly once (250, not 500)", (await balance(b1)) === 250, await balance(b1));
  check("one ledger row for the job", (await ledgerRows(safe.id)) === 1);

  const b2 = await openAccount("B2");
  const naive = await store.enqueue({
    jobType: "test.credit-naive",
    payload: { account: b2, amount: 250, crashOnAttempt: 1 },
  });
  const naiveJ = await waitFor(store, naive.id, (j) => j.status === "succeeded", 30_000);
  check(
    "CONTROL: same crash with a per-attempt key double-credits (500)",
    naiveJ?.attempts === 2 && (await balance(b2)) === 500,
    { attempts: naiveJ?.attempts, balance: await balance(b2) }
  );

  await supervisor.stop();
  await kill(reaper);
  await pool.end();

  const failures = checker.failures;
  console.log(failures === 0 ? "\nPASS: Phase 5 idempotency verified." : `\nFAIL: ${failures} check(s) failed.`);
  process.exitCode = failures === 0 ? 0 : 1;
}

main()
  .catch((err) => {
    console.error("idempotency test crashed:", err);
    process.exitCode = 1;
  })
  .finally(killAll);
