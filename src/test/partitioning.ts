import { Pool } from "pg";
import { Job } from "../job/types";
import { PostgresStore } from "../store/postgresStore";
import { createChecker, DB_URL, killAll, requireEmptyQueue, startProcess, superviseWorker } from "./harness";

// Phase 8 proof: partitioning by key.
//
// Contract: jobs sharing a partitionKey run one at a time, in the order
// their enqueue committed; a failing head blocks its key (through its
// backoff) until it succeeds, dead-letters or is cancelled.
//
// Part A (store only, deterministic):
//   A1 the claim rule, step by step: head-only, retry backoff blocks the
//      key, dead-letter and cancel unblock it, priority only between keys,
//      idempotent re-enqueue keeps its seq.
//   A2 the database itself refuses a second claimed job in a key.
//   A3 the race only that index can catch: a DLQ replay makes an OLD job
//      pending while another claim in the same key is still uncommitted.
//      claim() must wait, lose cleanly (23505 -> retry) and return null.
//   A4 the race only the enqueue lock can catch: a slow enqueue takes its
//      seq first but commits after a fast one. Run order must still be
//      commit order.
//
// Part B (4 supervised workers + reaper, live): 8 contended keys, a key
//   whose head fails once (backoff), a key whose head crashes its worker
//   twice (lease expiry -> dead-letter), and unkeyed jobs. Checked two
//   independent ways:
//     - job_events: no job is ever claimed while an older job of its key
//       is unfinished, and no two jobs of a key are claimed at once;
//     - the probe handler's own advisory lock (an OVERLAP dead-letters).
//   Plus a non-vacuity check: different keys DID run in parallel.
//
// Run with NO other workers, reapers or schedulers, and an empty queue.
//
// Usage:
//   npx ts-node src/test/partitioning.ts

const checker = createChecker();
const { check } = checker;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const TEST_HANDLERS = ["./src/test/testHandlers.ts"];
const run = Date.now().toString(36); // keys are unique per run
const key = (name: string) => `pt-${run}-${name}`;

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  await requireEmptyQueue(pool);

  try {
    await partA(pool, store);
    await partB(pool, store);
  } finally {
    await killAll();
    await pool.query(`DROP TRIGGER IF EXISTS test_slow_insert ON jobs`).catch(() => {});
    await pool.query(`DROP FUNCTION IF EXISTS test_slow_insert()`).catch(() => {});
    await pool.end();
  }

  console.log(checker.failures === 0 ? "\nPASS" : `\nFAIL (${checker.failures})`);
  process.exit(checker.failures === 0 ? 0 : 1);
}

// ---------------------------------------------------------------------------

async function partA(pool: Pool, store: PostgresStore) {
  const enq = (name: string, k: string | null, extra: Partial<Parameters<PostgresStore["enqueue"]>[0]> = {}) =>
    store.enqueue({ jobType: "test.partition-probe", payload: { name }, partitionKey: k, ...extra });
  const claim = (w = "pt-a") => store.claim(w, 60_000);
  const name = (j: Job | null) => (j ? (j.payload as { name: string }).name : null);

  console.log("A1. claim rule");
  const K = key("A"), L = key("B");
  const a1 = await enq("a1", K);
  const a2 = await enq("a2", K);
  const a3 = await enq("a3", K);
  const b1 = await enq("b1", L);
  const u1 = await enq("u1", null);
  check("keyed jobs get increasing seqs, unkeyed get none",
    a1.partitionSeq! < a2.partitionSeq! && a2.partitionSeq! < a3.partitionSeq! && u1.partitionSeq === null && u1.partitionKey === null,
    [a1.partitionSeq, a2.partitionSeq, a3.partitionSeq, u1.partitionSeq]);

  const c1 = await claim("w1");
  const c2 = await claim("w2");
  const c3 = await claim("w3");
  const c4 = await claim("w4");
  check("only the head of each key is claimable (a1, then b1, u1, then nothing)",
    [name(c1), name(c2), name(c3), name(c4)].join() === "a1,b1,u1,", [name(c1), name(c2), name(c3), name(c4)]);

  await store.complete(a1.id, "w1");
  const c5 = await claim("w5");
  check("finishing the head releases the next job in its key", name(c5) === "a2", name(c5));

  await store.fail(a2.id, "w5", "boom", true); // retryable: pending again, run_at ~4s out
  const c6 = await claim("w6");
  check("a head waiting out its retry backoff blocks its key (a3 is due but not claimable)", c6 === null, name(c6));

  await pool.query(`UPDATE jobs SET run_at = now() WHERE id = $1`, [a2.id]); // skip the backoff
  const c7 = await claim("w7");
  check("the retried head runs before anything behind it", name(c7) === "a2", name(c7));

  await store.fail(a2.id, "w7", "fatal", false); // terminal: dead-letter
  const c8 = await claim("w8");
  check("a dead-lettered head unblocks its key", name(c8) === "a3", name(c8));
  await store.complete(a3.id, "w8");
  await store.complete(b1.id, "w2");
  await store.complete(u1.id, "w3");

  const C = key("C");
  const x1 = await enq("x1", C);
  await enq("x2", C);
  await store.cancel(x1.id);
  const c9 = await claim("w9");
  check("a cancelled head unblocks its key", name(c9) === "x2", name(c9));
  await store.complete(c9!.id, "w9");

  const D = key("D");
  await enq("d1", D, { priority: 0 });
  await enq("d2", D, { priority: 100 });
  await enq("e", null, { priority: 50 });
  const p1 = await claim("p1");
  const p2 = await claim("p2");
  const p3 = await claim("p3");
  check("priority orders heads across keys; it never lets a job overtake its own key (e, d1, then nothing)",
    [name(p1), name(p2), name(p3)].join() === "e,d1,", [name(p1), name(p2), name(p3)]);
  await store.complete(p1!.id, "p1");
  await store.complete(p2!.id, "p2");
  const p4 = await claim("p4");
  check("...and d2 runs once d1 is done", name(p4) === "d2", name(p4));
  await store.complete(p4!.id, "p4");

  const I = key("I");
  const i1 = await enq("i1", I, { idempotencyKey: `${I}-once` });
  const i2 = await enq("i1-again", I, { idempotencyKey: `${I}-once` });
  check("an idempotent re-enqueue returns the original job and seq", i1.id === i2.id && i1.partitionSeq === i2.partitionSeq);
  await store.cancel(i1.id);

  console.log("A2. the database enforces one claimed job per key");
  const X = key("X");
  const y1 = await enq("y1", X);
  const y2 = await enq("y2", X);
  const cy = await claim("wy");
  type PgErr = { code?: string; constraint?: string };
  const caught: { err: PgErr | null } = { err: null };
  try {
    await pool.query(
      `UPDATE jobs SET status = 'claimed', claimed_by = 'rogue', claimed_at = now(), lease_expires_at = now() + interval '1 min'
       WHERE id = $1`,
      [y2.id]
    );
  } catch (e) {
    caught.err = e as PgErr;
  }
  const err = caught.err;
  check("a direct UPDATE making a 2nd job of a key 'claimed' is rejected (23505)",
    cy?.id === y1.id && err?.code === "23505" && err?.constraint === "uq_jobs_one_claimed_per_partition", err);
  // If the UPDATE wrongly went through, undo it so the rest of the run
  // still exercises the later steps.
  if (!err) await pool.query(`UPDATE jobs SET status = 'pending', claimed_by = NULL WHERE id = $1`, [y2.id]);
  await store.complete(y1.id, "wy");
  const cy2 = await claim("wy2");
  await store.complete(cy2!.id, "wy2");

  console.log("A3. replay vs in-flight claim: the index is the backstop");
  const R = key("R");
  const r0 = await enq("r0", R);
  await claim("wr0");
  await store.fail(r0.id, "wr0", "dies", false); // r0: dead_letter
  const r1 = await enq("r1", R);
  const inflight = await pool.connect();
  try {
    // Another worker's claim of r1, caught between its UPDATE and COMMIT.
    await inflight.query("BEGIN");
    await inflight.query(
      `UPDATE jobs SET status = 'claimed', claimed_by = 'inflight', claimed_at = now(),
              lease_expires_at = now() + interval '1 min', attempts = attempts + 1
       WHERE id = $1`,
      [r1.id]
    );
    // An operator replays r0 meanwhile. It is OLDER than r1, and the
    // in-flight claim is invisible, so the claim rule calls r0 runnable.
    const replay = await store.retryDeadLetter(r0.id);
    let settled = false;
    const pending = store.claim("wr-race", 60_000).then((j) => ((settled = true), j));
    await sleep(500);
    check("the racing claim blocks on the index instead of taking r0", !settled && replay.ok);
    await inflight.query("COMMIT");
    const got = await pending;
    check("once the other claim commits, it loses cleanly (null, no error)", got === null, name(got));
  } finally {
    inflight.release();
  }
  const { rows: rc } = await pool.query(
    `SELECT count(*)::int AS n FROM jobs WHERE partition_key = $1 AND status = 'claimed'`, [R]);
  check("still exactly one claimed job in the key", rc[0].n === 1, rc[0].n);
  await store.complete(r1.id, "inflight");
  const cr = await claim("wr2");
  check("r0 (the replay) runs after r1 finishes", name(cr) === "r0", name(cr));
  await store.complete(cr!.id, "wr2");

  console.log("A4. a slow enqueue cannot be overtaken by a later one in the same key");
  // Test-only fixture: makes INSERTs carrying payload.slowInsertMs sleep
  // AFTER the row (and its seq) is formed, BEFORE commit. Dropped in main().
  await pool.query(`
    CREATE OR REPLACE FUNCTION test_slow_insert() RETURNS trigger AS $$
    BEGIN
      IF NEW.payload ? 'slowInsertMs' THEN PERFORM pg_sleep((NEW.payload->>'slowInsertMs')::int / 1000.0); END IF;
      RETURN NEW;
    END $$ LANGUAGE plpgsql`);
  await pool.query(`DROP TRIGGER IF EXISTS test_slow_insert ON jobs`);
  await pool.query(`CREATE TRIGGER test_slow_insert BEFORE INSERT ON jobs FOR EACH ROW EXECUTE FUNCTION test_slow_insert()`);
  const S = key("S");
  const returned: string[] = [];
  const t0 = Date.now();
  const slow = store
    .enqueue({ jobType: "test.partition-probe", payload: { name: "slow", slowInsertMs: 700 }, partitionKey: S })
    .then((j) => (returned.push("slow"), j));
  await sleep(150);
  const fast = store
    .enqueue({ jobType: "test.partition-probe", payload: { name: "fast" }, partitionKey: S })
    .then((j) => (returned.push("fast"), { j, ms: Date.now() - t0 }));
  const [sj, fr] = await Promise.all([slow, fast]);
  await pool.query(`DROP TRIGGER test_slow_insert ON jobs`);
  check("the fast enqueue waited for the slow one's commit", fr.ms >= 600 && returned.join() === "slow,fast",
    { returned, fastMs: fr.ms });
  const s1 = await claim("ws1");
  await store.complete(s1!.id, "ws1");
  const s2 = await claim("ws2");
  await store.complete(s2!.id, "ws2");
  check("run order = commit order (slow, fast)", `${name(s1)},${name(s2)}` === returned.join(),
    { ran: [name(s1), name(s2)], committed: returned, seqs: [sj.partitionSeq, fr.j.partitionSeq] });
}

// ---------------------------------------------------------------------------

async function partB(pool: Pool, store: PostgresStore) {
  console.log("B.  live: 4 workers, reaper, contended keys, a retry and a poison head");
  const ids: string[] = [];
  const enq = async (jobType: string, k: string | null, payload: object, maxAttempts = 5) => {
    const j = await store.enqueue({ jobType, payload: { key: k, ...payload }, partitionKey: k, maxAttempts });
    ids.push(j.id);
    return j;
  };

  const hot = Array.from({ length: 8 }, (_, i) => key(`hot${i}`));
  // Interleave keys so every key has a backlog from the start.
  for (let n = 0; n < 15; n++) {
    for (const k of hot) await enq("test.partition-probe", k, { holdMs: 20 + Math.floor(Math.random() * 60) });
  }
  for (let n = 0; n < 30; n++) await enq("test.partition-probe", null, { holdMs: 40 });

  const F = key("flaky");
  const f1 = await enq("test.partition-probe", F, { holdMs: 50, failUntilAttempt: 2 }); // fails once: ~4s backoff
  for (let n = 0; n < 3; n++) await enq("test.partition-probe", F, { holdMs: 20 });

  const P = key("poison");
  const p1 = await enq("test.crash", P, {}, 2); // kills its worker on both attempts, then dead-letters
  for (let n = 0; n < 3; n++) await enq("test.partition-probe", P, { holdMs: 20 });

  const env = { LEASE_DURATION_MS: "3000", POLL_INTERVAL_MS: "50", REAPER_INTERVAL_MS: "500" };
  const workers = Array.from({ length: 4 }, (_, i) => superviseWorker(`w${i}`, env, TEST_HANDLERS));
  startProcess("reaper", "src/reaper.ts", env);

  const deadline = Date.now() + 60_000;
  let open = ids.length;
  while (Date.now() < deadline) {
    const { rows } = await pool.query(
      `SELECT count(*)::int AS n FROM jobs WHERE id = ANY($1) AND status IN ('pending', 'claimed')`, [ids]);
    open = rows[0].n;
    if (open === 0) break;
    await sleep(250);
  }
  const deaths = workers.reduce((s, w) => s + w.deaths, 0);
  await Promise.all(workers.map((w) => w.stop()));
  await killAll();
  check("all jobs reached a final state", open === 0, { open });

  const { rows: jobs } = await pool.query(
    `SELECT id, job_type, status, partition_key, partition_seq::float8 AS seq, last_error FROM jobs WHERE id = ANY($1)`, [ids]);
  const byId = new Map(jobs.map((j) => [j.id, j]));
  const probes = jobs.filter((j) => j.job_type === "test.partition-probe");
  check("every probe job succeeded", probes.every((j) => j.status === "succeeded"),
    probes.filter((j) => j.status !== "succeeded").map((j) => [j.partition_key, j.status, j.last_error]));
  check("the probe never saw two jobs of one key running at once (no OVERLAP)",
    !jobs.some((j) => String(j.last_error ?? "").startsWith("OVERLAP")));
  const p1row = byId.get(p1.id);
  check("the poison head crashed 2 workers and was dead-lettered", p1row.status === "dead_letter" && deaths === 2,
    { status: p1row.status, deaths });

  // Ordering, from the history table. Event ids are taken inside the
  // transitions themselves, so per key they are in true transition order.
  const { rows: evs } = await pool.query(
    `SELECT id::float8 AS id, job_id, event, from_status, to_status FROM job_events
     WHERE job_id = ANY($1) ORDER BY id`, [ids]);
  const finishedAt = new Map<string, number>(); // job -> id of the event that ended it
  for (const e of evs) if (["succeeded", "dead_letter", "cancelled"].includes(e.to_status)) finishedAt.set(e.job_id, e.id);

  let overtakes = 0, concurrent = 0, maxParallel = 0;
  const runningInKey = new Map<string, string>();
  const runningAll = new Set<string>();
  const examples: unknown[] = [];
  for (const e of evs) {
    const j = byId.get(e.job_id);
    const k: string | null = j.partition_key;
    if (e.to_status === "claimed") {
      runningAll.add(e.job_id);
      maxParallel = Math.max(maxParallel, runningAll.size);
      if (k) {
        if (runningInKey.has(k)) concurrent++;
        runningInKey.set(k, e.job_id);
        // Strict order: every OLDER job of this key must already be finished.
        for (const o of jobs) {
          if (o.partition_key === k && o.seq < j.seq && !((finishedAt.get(o.id) ?? Infinity) < e.id)) {
            overtakes++;
            if (examples.length < 3) examples.push({ key: k, claimed: j.seq, unfinishedOlder: o.seq });
          }
        }
      }
    } else if (e.from_status === "claimed") {
      runningAll.delete(e.job_id);
      if (k && runningInKey.get(k) === e.job_id) runningInKey.delete(k);
    }
  }
  check("no job was claimed while an older job of its key was unfinished", overtakes === 0, { overtakes, examples });
  check("no key ever had two jobs claimed at once", concurrent === 0, { concurrent });
  check("different keys did run in parallel (the test isn't vacuous)", maxParallel >= 3, { maxParallel });

  const f1Events = evs.filter((e) => e.job_id === f1.id).map((e) => e.event).join(" > ");
  check("the flaky head retried in place: claimed > retry_scheduled > claimed > succeeded",
    f1Events === "enqueued > claimed > retry_scheduled > claimed > succeeded", f1Events);
  const p1Events = evs.filter((e) => e.job_id === p1.id).map((e) => e.event).join(" > ");
  check("the poison head: claimed > lease_expired > claimed > lease_expired (to dead_letter)",
    p1Events === "enqueued > claimed > lease_expired > claimed > lease_expired", p1Events);
}

main().catch(async (err) => {
  console.error(err);
  await killAll();
  process.exit(1);
});
