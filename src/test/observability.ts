import { Pool } from "pg";
import { generateApiKey } from "../api/auth";
import { JobEvent } from "../job/types";
import { PostgresStore } from "../store/postgresStore";
import {
  createChecker,
  DB_URL,
  kill,
  killAll,
  requireEmptyQueue,
  startProcess,
  superviseWorker,
} from "./harness";

// Phase 7 proof: transition history, metrics, DLQ replay.
//
// Part A (store only, no processes): every transition kind produces
//   exactly the expected event, with the right worker, error and
//   duration. Heartbeats and idempotent re-enqueues produce none, a
//   rolled-back transition leaves none, and the reaper's
//   "lease_expired" tag doesn't leak onto the pooled connection.
//
// Part B (API + 2 supervised workers + reaper, under load): a global
//   invariant is checked every ~150ms WHILE jobs move:
//     every job's events form a chain (first from NULL, each from = the
//     previous to) ending at the job's current status.
//   One SQL statement sees one snapshot, so a transition whose event
//   committed separately (or not at all) would show up as a broken link
//   or a stale tail. Plus exact event sequences for a flaky job and a
//   poison job, and /metrics deltas that must match the workload.
//
// Part C (DLQ replay): 8 concurrent bulk replays over the same 200 dead
//   letters. Each job must be replayed by exactly one call.
//
// Run with NO other workers, reapers or schedulers, and an empty queue.
//
// Usage:
//   npx ts-node src/test/observability.ts

const checker = createChecker();
const { check } = checker;
const TEST_HANDLERS = ["./src/test/testHandlers.ts"];
const API_PORT = 3011;
const API = `http://localhost:${API_PORT}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const kinds = (evs: JobEvent[]) => evs.map((e) => e.event).join(" > ");
const last = <T>(xs: T[]) => xs[xs.length - 1];

const CHAIN_SQL = `
  WITH e AS (
    SELECT job_id, from_status, to_status,
           lag(to_status) OVER (PARTITION BY job_id ORDER BY id) AS prev_to,
           row_number()   OVER (PARTITION BY job_id ORDER BY id) AS rn,
           row_number()   OVER (PARTITION BY job_id ORDER BY id DESC) AS rn_desc
    FROM job_events
  )
  SELECT
    (SELECT count(*) FROM e WHERE rn = 1 AND from_status IS NOT NULL)::int                AS bad_start,
    (SELECT count(*) FROM e WHERE rn > 1 AND from_status IS DISTINCT FROM prev_to)::int  AS broken_links,
    (SELECT count(*) FROM jobs j LEFT JOIN e ON e.job_id = j.id AND e.rn_desc = 1
       WHERE e.to_status IS DISTINCT FROM j.status)::int                                AS stale_tail,
    (SELECT count(*) FROM jobs)::int                                                    AS jobs`;

async function chain(pool: Pool) {
  const { rows } = await pool.query(CHAIN_SQL);
  const r = rows[0];
  return { ...r, ok: r.bad_start === 0 && r.broken_links === 0 && r.stale_tail === 0 };
}

// Since Phase 10 the API needs a key: main() creates a temporary
// operator key (replay needs operator) and deletes it at the end.
let apiKey = "";
const apiFetch = (url: string, init: RequestInit = {}) =>
  fetch(url, { ...init, headers: { ...(init.headers as Record<string, string> | undefined), authorization: `Bearer ${apiKey}` } });

async function scrape(): Promise<Map<string, number>> {
  const text = await (await apiFetch(`${API}/metrics`)).text();
  const m = new Map<string, number>();
  for (const line of text.split("\n")) {
    if (!line || line.startsWith("#")) continue;
    const i = line.lastIndexOf(" ");
    m.set(line.slice(0, i), Number(line.slice(i + 1)));
  }
  return m;
}
const evTotal = (m: Map<string, number>, ev: string) => m.get(`taskqueue_job_events_total{event="${ev}"}`) ?? 0;

async function waitForApi() {
  for (let i = 0; i < 100; i++) {
    try {
      if ((await fetch(`${API}/api/health`)).ok) return;
    } catch {}
    await sleep(100);
  }
  throw new Error("API did not start");
}

async function main() {
  const pool = new Pool({ connectionString: DB_URL, max: 20 });
  const store = new PostgresStore(pool);
  await requireEmptyQueue(pool);
  const k = generateApiKey();
  const testKey = await store.createApiKey({ name: `observability-${Date.now()}`, role: "operator", keyHash: k.keyHash, keyPrefix: k.keyPrefix });
  apiKey = k.key;
  const tag = `obs-${Date.now()}`;

  // ---------------------------------------------------------------- A
  console.log("part A: one event per transition, recorded by the database");
  const W = "obs-worker";

  const e1 = await store.enqueue({ jobType: "example.job", payload: {}, idempotencyKey: `${tag}-dup` });
  await store.enqueue({ jobType: "example.job", payload: {}, idempotencyKey: `${tag}-dup` });
  check("enqueue -> one 'enqueued' event; idempotent re-enqueue adds none", kinds(await store.getJobEvents(e1.id)) === "enqueued");
  const first = (await store.getJobEvents(e1.id))[0];
  check("first event starts from NULL, attempt 0", first.fromStatus === null && first.toStatus === "pending" && first.attempt === 0, first);

  // claim -> heartbeat -> complete
  const c1 = await store.claim(W, 10_000);
  await store.heartbeat(c1!.id, W, 10_000);
  await store.heartbeat(c1!.id, W, 10_000);
  await sleep(150);
  await store.complete(c1!.id, W);
  let evs = await store.getJobEvents(e1.id);
  check("claim + 2 heartbeats + complete -> enqueued > claimed > succeeded", kinds(evs) === "enqueued > claimed > succeeded", kinds(evs));
  check("claimed event names the worker, attempt 1", evs[1].workerId === W && evs[1].attempt === 1, evs[1]);
  check(
    "succeeded event: same worker, duration >= 150ms, no error",
    evs[2].workerId === W && (evs[2].durationMs ?? 0) >= 150 && evs[2].error === null,
    evs[2]
  );

  // retryable failure
  const e2 = await store.enqueue({ jobType: "example.job", payload: {} });
  await store.claim(W, 10_000);
  await store.fail(e2.id, W, "boom (transient)", true);
  evs = await store.getJobEvents(e2.id);
  check(
    "retryable fail -> retry_scheduled, claimed -> pending, carries the error",
    last(evs).event === "retry_scheduled" && last(evs).fromStatus === "claimed" && last(evs).toStatus === "pending" && last(evs).error === "boom (transient)",
    last(evs)
  );
  await store.cancel(e2.id); // in backoff; get it out of the way

  // terminal failure, then single replay
  const e3 = await store.enqueue({ jobType: "example.job", payload: {} });
  await store.claim(W, 10_000);
  await store.fail(e3.id, W, "bad payload", false);
  await store.retryDeadLetter(e3.id);
  evs = await store.getJobEvents(e3.id);
  check("terminal fail then replay -> ... dead_lettered > replayed", kinds(evs) === "enqueued > claimed > dead_lettered > replayed", kinds(evs));
  check("dead_lettered carries the error; replayed has none and attempt 0", evs[2].error === "bad payload" && evs[3].error === null && evs[3].attempt === 0, evs.slice(2));
  await store.cancel(e3.id);

  // cancel
  const e4 = await store.enqueue({ jobType: "example.job", payload: {}, delayMs: 60_000 });
  await store.cancel(e4.id);
  evs = await store.getJobEvents(e4.id);
  check("cancel -> cancelled event with the reason", kinds(evs) === "enqueued > cancelled" && evs[1].error === "cancelled by user", evs);

  // lease expiry: requeue, then dead-letter on the final attempt
  const e5 = await store.enqueue({ jobType: "example.job", payload: {}, maxAttempts: 2 });
  for (let i = 0; i < 2; i++) {
    await store.claim(`${W}-${i}`, 1_000);
    await sleep(1_200);
    await store.requeueExpiredLeases();
  }
  evs = await store.getJobEvents(e5.id);
  check(
    "reaper transitions are tagged lease_expired, not retry/dead_lettered",
    kinds(evs) === "enqueued > claimed > lease_expired > claimed > lease_expired",
    kinds(evs)
  );
  check(
    "...first requeues (to pending), the final attempt dead-letters",
    evs[2].toStatus === "pending" && evs[4].toStatus === "dead_letter",
    evs.map((e) => e.toStatus)
  );
  check(
    "...each names the worker that went silent and how long it held the job (>= lease)",
    evs[2].workerId === `${W}-0` && evs[4].workerId === `${W}-1` && (evs[2].durationMs ?? 0) >= 1_000,
    evs.slice(2)
  );
  await store.retryDeadLetter(e5.id);
  await store.cancel(e5.id);

  // the cause tag must not outlive the reaper's transaction
  const onePool = new Pool({ connectionString: DB_URL, max: 1 });
  await new PostgresStore(onePool).requeueExpiredLeases();
  const leaked = (await onePool.query(`SELECT current_setting('taskqueue.event_cause', true) AS v`)).rows[0].v;
  check("lease_expired tag does not leak onto the pooled connection", !leaked, leaked);
  await onePool.end();

  // a rolled-back transition leaves no event
  const e6 = await store.enqueue({ jobType: "example.job", payload: {}, delayMs: 60_000 });
  const client = await pool.connect();
  await client.query("BEGIN");
  await client.query(`UPDATE jobs SET status = 'cancelled' WHERE id = $1`, [e6.id]);
  await client.query("ROLLBACK");
  client.release();
  check("a rolled-back transition leaves no event", kinds(await store.getJobEvents(e6.id)) === "enqueued");
  await store.cancel(e6.id);

  // ---------------------------------------------------------------- B
  console.log("part B: real workers under load, history consistent at every instant");
  startProcess("api", "src/api/server.ts", { API_PORT: String(API_PORT) });
  await waitForApi();
  const before = await scrape();

  const reaper = startProcess("reaper", "src/reaper.ts", { REAPER_INTERVAL_MS: "300" });
  const workerEnv = { LEASE_DURATION_MS: "2000", POLL_INTERVAL_MS: "100", PROCESS_TIME_MS: "150" };
  const workers = [superviseWorker("w1", workerEnv, TEST_HANDLERS), superviseWorker("w2", workerEnv, TEST_HANDLERS)];

  // Chain checker running alongside the load.
  let watching = true;
  const snapshots: { ok: boolean }[] = [];
  const watcher = (async () => {
    while (watching) {
      snapshots.push(await chain(pool));
      await sleep(150);
    }
  })();

  const STRESS = 60;
  const DLQ_N = 200;
  const stress = await Promise.all(
    Array.from({ length: STRESS }, (_, i) => store.enqueue({ jobType: "stress.test", payload: { i } }))
  );
  const flaky = await store.enqueue({ jobType: "test.flaky", payload: { succeedOnAttempt: 2, holdMs: 200 } });
  const poison = await store.enqueue({ jobType: "test.crash", payload: {}, maxAttempts: 2 });
  const doomedType = `test.unregistered-${tag}`; // no handler: terminal on first run
  const doomed = await Promise.all(
    Array.from({ length: DLQ_N }, () => store.enqueue({ jobType: doomedType, payload: {} }))
  );

  // One aggregate poll instead of 262 per-job pollers competing with
  // the workers for connections.
  const succeedIds = [...stress.map((j) => j.id), flaky.id];
  const deadIds = [poison.id, ...doomed.map((j) => j.id)];
  let settled = false;
  for (const deadline = Date.now() + 90_000; Date.now() < deadline; await sleep(250)) {
    const { rows } = await pool.query(
      `SELECT count(*) FILTER (WHERE id = ANY($1::uuid[]) AND status = 'succeeded')::int AS ok,
              count(*) FILTER (WHERE id = ANY($2::uuid[]) AND status = 'dead_letter')::int AS dead
       FROM jobs WHERE id = ANY($1::uuid[]) OR id = ANY($2::uuid[])`,
      [succeedIds, deadIds]
    );
    if (rows[0].ok === succeedIds.length && rows[0].dead === deadIds.length) {
      settled = true;
      break;
    }
  }
  check("whole workload reached its final states", settled);

  watching = false;
  await watcher;
  const bad = snapshots.filter((s) => !s.ok);
  check(`history chain held in all ${snapshots.length} snapshots taken during the load`, snapshots.length >= 10 && bad.length === 0, bad.slice(0, 3));

  evs = await store.getJobEvents(flaky.id);
  check("flaky job: enqueued > claimed > retry_scheduled > claimed > succeeded", kinds(evs) === "enqueued > claimed > retry_scheduled > claimed > succeeded", kinds(evs));
  const flakyRow = await store.getById(flaky.id);
  check(
    "...its succeeded event has no error, though the row still keeps last_error",
    last(evs).error === null && flakyRow?.lastError !== null,
    { event: last(evs).error, row: flakyRow?.lastError }
  );

  evs = await store.getJobEvents(poison.id);
  check(
    "poison job: claimed > lease_expired twice, the second to dead_letter, 2 worker deaths",
    kinds(evs) === "enqueued > claimed > lease_expired > claimed > lease_expired" &&
      last(evs).toStatus === "dead_letter" &&
      workers[0].deaths + workers[1].deaths === 2,
    { seq: kinds(evs), deaths: workers.map((w) => w.deaths) }
  );

  const after = await scrape();
  const delta = (ev: string) => evTotal(after, ev) - evTotal(before, ev);
  const expected = {
    enqueued: STRESS + 2 + DLQ_N,
    claimed: STRESS + 2 + 2 + DLQ_N, // flaky and poison run twice
    succeeded: STRESS + 1,
    retry_scheduled: 1,
    lease_expired: 2,
    dead_lettered: DLQ_N,
  };
  const got = Object.fromEntries(Object.keys(expected).map((k) => [k, delta(k)]));
  check("/metrics event counters moved by exactly the workload", JSON.stringify(got) === JSON.stringify(expected), { got, expected });
  const p50 = after.get(`taskqueue_job_run_seconds{quantile="0.5",window="300s"}`);
  check("run-time p50 reflects the 150ms handlers (0.15s..0.6s)", p50 !== undefined && p50 >= 0.15 && p50 < 0.6, p50);
  check(
    "dead-letter gauge counts the doomed type",
    after.get(`taskqueue_dead_letter_jobs{job_type="${doomedType}"}`) === DLQ_N,
    after.get(`taskqueue_dead_letter_jobs{job_type="${doomedType}"}`)
  );

  await Promise.all(workers.map((w) => w.stop()));
  await kill(reaper);

  // Queue lag: with no workers, a due job just ages.
  const idle = await store.enqueue({ jobType: "example.job", payload: {} });
  await sleep(1_500);
  const lag = (await scrape()).get("taskqueue_oldest_ready_job_age_seconds") ?? 0;
  check("oldest-ready-job age grows while nothing claims (>= 1.4s)", lag >= 1.4, lag);
  await store.cancel(idle.id);
  const lag0 = (await scrape()).get("taskqueue_oldest_ready_job_age_seconds");
  check("...and drops to 0 when the queue is empty", lag0 === 0, lag0);

  const viaApi = await (await apiFetch(`${API}/api/jobs/${flaky.id}/events`)).json();
  check("GET /api/jobs/:id/events returns the same history", Array.isArray(viaApi) && viaApi.length === 5 && viaApi[4].event === "succeeded");
  check("...404 for an unknown job", (await apiFetch(`${API}/api/jobs/00000000-0000-4000-8000-000000000000/events`)).status === 404);
  const mj: any = await (await apiFetch(`${API}/api/metrics?window=60`)).json();
  check("GET /api/metrics returns a snapshot for the requested window", mj?.window?.seconds === 60 && typeof mj?.oldestReadySeconds === "number", mj?.window);
  check("...bad window -> 400", (await apiFetch(`${API}/api/metrics?window=abc`)).status === 400);

  // ---------------------------------------------------------------- C
  console.log("part C: concurrent bulk replays never replay a job twice");
  const results = await Promise.all(
    Array.from({ length: 8 }, () => store.replayDeadLetters({ jobType: doomedType, limit: 1000 }))
  );
  const ids = results.flat().map((j) => j.id);
  check(
    `8 concurrent replays: ${DLQ_N} jobs replayed in total, no id twice`,
    ids.length === DLQ_N && new Set(ids).size === DLQ_N,
    { total: ids.length, distinct: new Set(ids).size, perCall: results.map((r) => r.length) }
  );
  const { rows: perJob } = await pool.query(
    `SELECT count(*) FILTER (WHERE e.event = 'replayed')::int AS n, j.status, j.attempts
     FROM jobs j LEFT JOIN job_events e ON e.job_id = j.id
     WHERE j.job_type = $1 GROUP BY j.id`,
    [doomedType]
  );
  check(
    "every doomed job has exactly one 'replayed' event and is pending with a fresh budget",
    perJob.length === DLQ_N && perJob.every((r) => r.n === 1 && r.status === "pending" && r.attempts === 0),
    perJob.filter((r) => !(r.n === 1 && r.status === "pending" && r.attempts === 0)).slice(0, 3)
  );
  const again = await store.replayDeadLetters({ jobType: doomedType, limit: 1000 });
  check("replaying again finds nothing", again.length === 0, again.length);

  // Through the API, with a limit: kill them again by hand (dead-letter
  // via the store's own path) and replay 50 of them.
  // Only doomed jobs are pending now. Claim until 60 are held rather than
  // calling claim() exactly 60 times: replay set run_at = now(), and if
  // Docker's clock steps back (~3s, see CLAUDE.md) mid-loop, the rest
  // aren't due for a moment and claim() returns null (seen: 36 of 60).
  for (let held = 0, deadline = Date.now() + 10_000; held < 60 && Date.now() < deadline; ) {
    if (await store.claim(W, 10_000)) held++;
    else await sleep(100);
  }
  const { rows: claimedNow } = await pool.query(`SELECT id FROM jobs WHERE job_type = $1 AND status = 'claimed'`, [doomedType]);
  for (const r of claimedNow) await store.fail(r.id, W, "still no handler", false);
  const api = await apiFetch(`${API}/api/dead-letter/replay`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ jobType: doomedType, limit: 50 }),
  });
  const body: any = await api.json();
  check("POST /api/dead-letter/replay honours limit (60 dead, 50 replayed)", api.status === 200 && body.replayed === 50 && claimedNow.length === 60, { status: api.status, replayed: body?.replayed, dead: claimedNow.length });
  const badLimit = await apiFetch(`${API}/api/dead-letter/replay`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ limit: 0 }),
  });
  check("...limit out of range -> 400", badLimit.status === 400);

  // Cleanup: nothing of ours left runnable.
  await pool.query(
    `UPDATE jobs SET status = 'cancelled', last_error = 'cancelled by user', updated_at = now()
     WHERE job_type = $1 AND status = 'pending'`,
    [doomedType]
  );

  const final = await chain(pool);
  check(`history chain holds for the whole table at the end (${final.jobs} jobs)`, final.ok, final);

  await pool.query(`DELETE FROM api_keys WHERE id = $1`, [testKey.id]);
  await pool.end();
  const failures = checker.failures;
  console.log(failures === 0 ? "\nPASS: Phase 7 observability verified." : `\nFAIL: ${failures} check(s) failed.`);
  process.exitCode = failures === 0 ? 0 : 1;
}

main()
  .catch((err) => {
    console.error("observability test crashed:", err);
    process.exitCode = 1;
  })
  .finally(killAll);
