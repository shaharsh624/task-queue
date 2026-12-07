import { Pool } from "pg";
import { InvalidScheduleError, nextFireTime, validateSchedule } from "../schedule/cron";
import { PostgresStore } from "../store/postgresStore";
import { createChecker, DB_URL, kill, killAll, requireEmptyQueue, startProcess, waitFor } from "./harness";

// Phase 6 proof: delayed jobs and cron schedules.
//
// A. Cron math (pure): DST-correct local times; bad input rejected.
// B. Delayed job: run_at = created_at + delay EXACTLY (both from the DB
//    clock in one statement), and it's not claimed before run_at.
// C. Store-level firing (no scheduler process):
//    - a schedule rewound 10s (scheduler "down") fires ONE job for the
//      missed window, not ten: coalescing;
//    - re-firing the same slot is absorbed by the idempotency key;
//    - re-upserting an unchanged definition keeps the pending slot.
// D. End to end: 2 schedulers + 1 worker on a 2-second cron. Slots must
//    be exactly 2s apart (no gaps, no duplicates), fired promptly, all
//    run; disabling stops firing; re-enabling does not backfill.
//
// Requires migration 0006. Run with NO other workers, reapers or
// schedulers running and an empty queue.
//
// Usage:
//   npx ts-node src/test/scheduling.ts

const checker = createChecker();
const { check } = checker;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const iso = (d: Date | null | undefined) => d?.toISOString();

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  await requireEmptyQueue(pool);
  const tag = `sched-${Date.now()}`;

  const jobsForSchedule = async (scheduleId: string) =>
    (
      await pool.query(
        `SELECT id, run_at, created_at, status FROM jobs
         WHERE idempotency_key LIKE $1 ORDER BY run_at`,
        [`schedule:${scheduleId}:%`]
      )
    ).rows as { id: string; run_at: Date; created_at: Date; status: string }[];

  // ---------------------------------------------------------------- A
  console.log("part A: cron math");
  const ny = "America/New_York"; // DST starts 2026-03-08 02:00 local
  check(
    "09:00 New York before DST is 14:00Z",
    iso(nextFireTime("0 9 * * *", ny, new Date("2026-03-06T00:00:00Z"))) === "2026-03-06T14:00:00.000Z"
  );
  check(
    "09:00 New York on DST day is 13:00Z (stays 9am local)",
    iso(nextFireTime("0 9 * * *", ny, new Date("2026-03-07T15:00:00Z"))) === "2026-03-08T13:00:00.000Z"
  );
  check(
    "next fire time is strictly after the given instant",
    iso(nextFireTime("*/2 * * * * *", "UTC", new Date("2026-01-01T00:00:02.000Z"))) === "2026-01-01T00:00:04.000Z"
  );
  for (const [expr, tz, why] of [
    ["* * * *", "UTC", "4 fields"],
    ["61 * * * *", "UTC", "minute 61"],
    ["* * * * *", "Mars/Olympus", "unknown timezone"],
  ] as const) {
    let rejected = false;
    try {
      validateSchedule(expr, tz);
    } catch (e) {
      rejected = e instanceof InvalidScheduleError;
    }
    check(`rejects ${why}`, rejected);
  }

  // A worker for parts B and D. Plain demo handlers; no test preloads.
  const worker = startProcess("worker", "src/worker.ts", { POLL_INTERVAL_MS: "100", PROCESS_TIME_MS: "50" });

  // ---------------------------------------------------------------- B
  console.log("part B: delayed job");
  const delayed = await store.enqueue({ jobType: "example.job", payload: { tag }, delayMs: 3000 });
  check(
    "run_at = created_at + 3000ms exactly (one DB clock)",
    delayed.runAt.getTime() - delayed.createdAt.getTime() === 3000,
    { diff: delayed.runAt.getTime() - delayed.createdAt.getTime() }
  );
  await sleep(2000);
  const early = await store.getById(delayed.id);
  check("still pending 2s in, with a worker polling every 100ms", early?.status === "pending", early?.status);
  const ran = await waitFor(store, delayed.id, (j) => j.status === "succeeded", 10_000);
  check(
    "runs once due, and was not claimed before run_at",
    ran !== null && ran.claimedAt !== null && ran.claimedAt.getTime() >= ran.runAt.getTime(),
    { runAt: iso(ran?.runAt), claimedAt: iso(ran?.claimedAt) }
  );

  // ---------------------------------------------------------------- C
  console.log("part C: firing, coalescing, duplicate guard, upsert");
  const every1s = await store.upsertSchedule({
    name: `${tag}-coalesce`,
    cronExpr: "* * * * * *", // every second
    jobType: "example.job",
    payload: { tag },
  });
  check("new schedule is enabled with a next_run_at", every1s.enabled && every1s.nextRunAt !== null, every1s);

  // Simulate 10s of scheduler downtime: the pending slot is 10s stale.
  const { rows: rewound } = await pool.query(
    `UPDATE schedules SET next_run_at = date_trunc('second', now()) - interval '10 seconds'
     WHERE id = $1 RETURNING next_run_at`,
    [every1s.id]
  );
  const staleSlot: Date = rewound[0].next_run_at;
  let firedForIt = 0;
  for (let i = 0; i < 20; i++) {
    const fired = (await store.fireDueSchedules(100)).filter((f) => f.scheduleName === every1s.name);
    firedForIt += fired.length;
    if (fired.length === 0) break;
  }
  const coalesced = await jobsForSchedule(every1s.id);
  check("10s of missed slots fire ONE job, not ten", firedForIt === 1 && coalesced.length === 1, {
    firedForIt,
    jobs: coalesced.length,
  });
  check(
    "that job's run_at is the missed slot (records when it was due)",
    coalesced[0]?.run_at.getTime() === staleSlot.getTime(),
    { runAt: iso(coalesced[0]?.run_at), staleSlot: iso(staleSlot) }
  );
  const afterFire = (await store.listSchedules()).find((s) => s.id === every1s.id)!;
  // "now" from the DATABASE clock, like the scheduler itself: Docker's
  // clock runs seconds behind Windows (measured 1.6s, later 2.5s), and
  // comparing a DB timestamp with Date.now() made this check flaky.
  const dbNow: Date = (await pool.query(`SELECT now() AS n`)).rows[0].n;
  check(
    "next_run_at jumped past now (missed slots skipped)",
    afterFire.nextRunAt !== null && afterFire.nextRunAt.getTime() > dbNow.getTime() - 1000 && afterFire.lastSlot?.getTime() === staleSlot.getTime(),
    { nextRunAt: iso(afterFire.nextRunAt), lastSlot: iso(afterFire.lastSlot), dbNow: iso(dbNow) }
  );

  // Fire the SAME slot again (as if the advance had been lost): only the
  // idempotency key stands between this and a duplicate job.
  await pool.query(`UPDATE schedules SET next_run_at = $2 WHERE id = $1`, [every1s.id, staleSlot]);
  const refired = (await store.fireDueSchedules(100)).find((f) => f.scheduleName === every1s.name);
  check(
    "re-firing an already-fired slot is reported as duplicate and creates no job",
    refired?.duplicate === true && (await jobsForSchedule(every1s.id)).length === 1,
    { refired, jobs: (await jobsForSchedule(every1s.id)).length }
  );
  await store.deleteSchedule(every1s.name);

  const hourly = { name: `${tag}-upsert`, cronExpr: "0 * * * *", jobType: "example.job" };
  const u1 = await store.upsertSchedule(hourly);
  await pool.query(`UPDATE schedules SET next_run_at = next_run_at + interval '7 seconds' WHERE id = $1`, [u1.id]);
  const marked = (await store.listSchedules()).find((s) => s.id === u1.id)!.nextRunAt!;
  const u2 = await store.upsertSchedule(hourly);
  check("re-upserting an unchanged definition keeps the pending slot", u2.nextRunAt?.getTime() === marked.getTime(), {
    before: iso(marked),
    after: iso(u2.nextRunAt),
  });
  const u3 = await store.upsertSchedule({ ...hourly, cronExpr: "30 * * * *" });
  check("changing the cron recomputes next_run_at", u3.nextRunAt?.getUTCMinutes() === 30, iso(u3.nextRunAt));
  await store.deleteSchedule(hourly.name);

  // ---------------------------------------------------------------- D
  console.log("part D: two schedulers + worker on a 2s cron");
  const s1 = startProcess("scheduler 1", "src/scheduler.ts", { SCHEDULER_INTERVAL_MS: "200" });
  const s2 = startProcess("scheduler 2", "src/scheduler.ts", { SCHEDULER_INTERVAL_MS: "200" });
  await sleep(2500); // let both boot so they really compete from the first slot
  const every2s = await store.upsertSchedule({
    name: `${tag}-every2s`,
    cronExpr: "*/2 * * * * *",
    jobType: "example.job",
    payload: { tag },
  });
  await sleep(9000);
  await store.setScheduleEnabled(every2s.name, false);
  const disabledAt = Date.now();
  const jobs = await jobsForSchedule(every2s.id);

  const slots = jobs.map((j) => j.run_at.getTime());
  const gaps = slots.slice(1).map((t, i) => t - slots[i]);
  check(`fired 4+ slots in ~9s (got ${jobs.length})`, jobs.length >= 4);
  check("no duplicate slots across two schedulers", new Set(slots).size === slots.length, slots.map((t) => new Date(t).toISOString()));
  check("consecutive slots exactly 2000ms apart (no gaps)", gaps.every((g) => g === 2000), gaps);
  check(
    "every slot is on an even second",
    slots.every((t) => t % 2000 === 0),
    slots.map((t) => new Date(t).toISOString())
  );
  const lateness = jobs.map((j) => j.created_at.getTime() - j.run_at.getTime());
  check("each slot enqueued within 1s of its time", lateness.every((l) => l >= 0 && l < 1000), lateness);

  const allRan = await Promise.all(jobs.map((j) => waitFor(store, j.id, (x) => x.status === "succeeded", 10_000)));
  check("every scheduled job ran to success", allRan.every((j) => j !== null), allRan.map((j) => j?.status));

  await sleep(Math.max(0, 3000 - (Date.now() - disabledAt)));
  check("disabled schedule fires nothing more", (await jobsForSchedule(every2s.id)).length === jobs.length, {
    before: jobs.length,
    after: (await jobsForSchedule(every2s.id)).length,
  });
  const enableNow: Date = (await pool.query(`SELECT now() AS n`)).rows[0].n; // DB clock, see above
  const reenabled = await store.setScheduleEnabled(every2s.name, true);
  const countAtEnable = (await jobsForSchedule(every2s.id)).length;
  check(
    "re-enabling schedules the next slot after now (no backfill of the paused window)",
    reenabled !== null && reenabled.nextRunAt!.getTime() > enableNow.getTime() && countAtEnable === jobs.length,
    { nextRunAt: iso(reenabled?.nextRunAt), dbNow: iso(enableNow), countAtEnable }
  );
  await store.deleteSchedule(every2s.name);

  await Promise.all([kill(s1), kill(s2), kill(worker)]);
  await pool.end();

  const failures = checker.failures;
  console.log(failures === 0 ? "\nPASS: Phase 6 scheduling verified." : `\nFAIL: ${failures} check(s) failed.`);
  process.exitCode = failures === 0 ? 0 : 1;
}

main()
  .catch((err) => {
    console.error("scheduling test crashed:", err);
    process.exitCode = 1;
  })
  .finally(killAll);
