import { Pool } from "pg";
import { PostgresStore } from "../store/postgresStore";
import { DB_URL, killAll, requireEmptyQueue, startProcess } from "./harness";

// Phase 8 load test: throughput of the real worker against the real
// claim query, unkeyed vs. partitioned, plus the cost of partitioning's
// known weak spot (a hot key with a deep backlog in front of other work).
//
// Per scenario:
//   1. Throughput: VACUUM (ANALYZE) the idle queue (equal starting state,
//      worst-case statistics; see migration 0009), seed N no-op jobs (stress.test with PROCESS_TIME_MS=0)
//      in ONE statement with run_at a few seconds ahead, start W workers
//      (they boot meanwhile), and measure on the DB clock from run_at to
//      the last success. jobs/s = N / that span.
//   2. Claim latency: a fresh seed of the same shape, due now, no workers;
//      time 30 sequential store.claim() calls (each followed by complete).
//      The first claim is HELD for the whole probe: for the hot-key
//      scenario that's the realistic steady state (some worker is busy
//      on the hot key, so all of its backlog is blocked).
// Load rows are deleted afterwards (pass --keep to leave them).
//
// Usage (no other workers running, empty queue):
//   npx ts-node src/test/loadTest.ts [workers=8] [jobs=2000]

const W = Number(process.argv[2] ?? 8);
const N = Number(process.argv[3] ?? 2000);
const KEEP = process.argv.includes("--keep");
const RUN = `load-${Date.now().toString(36)}`;
const BOOT_MS = 8000;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

interface Scenario {
  name: string;
  // Rows to seed: [count, partition key prefix + number of keys (or null), priority]
  groups: { count: number; keys: number | null; priority: number }[];
  // Only these groups are measured for throughput (default: all).
  measure?: (priority: number, keyed: boolean) => boolean;
}

const SCENARIOS: Scenario[] = [
  { name: "unkeyed", groups: [{ count: N, keys: null, priority: 0 }] },
  { name: `keyed, ${N / 10} keys x 10`, groups: [{ count: N, keys: N / 10, priority: 0 }] },
  { name: `keyed, 4 keys x ${N / 4} (max 4 in flight)`, groups: [{ count: N, keys: 4, priority: 0 }] },
  {
    // One key with a deep backlog at HIGHER priority than everything
    // else: every claim walks past its blocked rows to reach other work.
    name: `hot key: ${N} blocked ahead of ${N} unkeyed`,
    groups: [
      { count: N, keys: 1, priority: 1 },
      { count: N, keys: null, priority: 0 },
    ],
    measure: (_p, keyed) => !keyed,
  },
];

async function seed(pool: Pool, tag: string, s: Scenario, delayMs: number) {
  for (const [gi, g] of s.groups.entries()) {
    await pool.query(
      `INSERT INTO jobs (job_type, payload, priority, run_at, partition_key, partition_seq)
       SELECT 'stress.test', jsonb_build_object('load', $1::text, 'tag', $2::text),
              $3, now() + $4 * interval '1 millisecond',
              CASE WHEN $5::int IS NULL THEN NULL ELSE $1 || '-' || $2 || '-' || $6::int || '-' || (g % $5::int) END,
              CASE WHEN $5::int IS NULL THEN NULL ELSE nextval('job_partition_seq') END
       FROM generate_series(1, $7::int) g`,
      [RUN, tag, g.priority, delayMs, g.keys, gi, g.count]
    );
  }
}

async function throughput(pool: Pool, s: Scenario, idx: number) {
  const tag = `tp${idx}`;
  // Same starting state for every scenario. Without the VACUUM, each
  // scenario inherits the previous one's dead tuples (thousands of rows
  // churned) and later scenarios look slower for no reason of their own:
  // that's what first made keyed look 1.8x slower than unkeyed.
  // The ANALYZE runs while the queue is idle, on purpose: worst-case
  // statistics followed by a burst is what made the planner pick a bad
  // plan for the partition probe before migration 0009.
  await pool.query(`VACUUM (ANALYZE) jobs, job_events`);
  await seed(pool, tag, s, BOOT_MS);
  const { rows: t } = await pool.query(
    `SELECT min(run_at) AS start FROM jobs WHERE payload->>'load' = $1 AND payload->>'tag' = $2`, [RUN, tag]);
  const workers = Array.from({ length: W }, (_, i) =>
    startProcess(`w${i}`, "src/worker.ts", { PROCESS_TIME_MS: "0", POLL_INTERVAL_MS: "20" }, [], { quiet: true }));

  const measured = (p: number, keyed: boolean) => (s.measure ? s.measure(p, keyed) : true);
  const target = s.groups.filter((g) => measured(g.priority, g.keys !== null)).reduce((a, g) => a + g.count, 0);
  const deadline = Date.now() + BOOT_MS + 180_000;
  let done = 0;
  while (Date.now() < deadline) {
    const { rows } = await pool.query(
      `SELECT count(*)::int AS n FROM jobs
       WHERE payload->>'load' = $1 AND payload->>'tag' = $2 AND status = 'succeeded'
         AND (partition_key IS NOT NULL OR $3) AND (partition_key IS NULL OR $4)`,
      [RUN, tag, measured(0, false), measured(1, true)]
    );
    done = rows[0].n;
    if (done >= target) break;
    await sleep(250);
  }
  await Promise.all(workers.map((w) => new Promise<void>((r) => (w.once("exit", () => r()), w.kill("SIGKILL")))));
  // Whatever the workers didn't get to (the hot key's tail) is not part
  // of the measurement; take it out of the queue.
  await pool.query(
    `UPDATE jobs SET status = 'cancelled', last_error = 'load test: not measured'
     WHERE payload->>'load' = $1 AND status IN ('pending', 'claimed')`, [RUN]);

  // The window ends when the measured jobs are all done; the rate counts
  // EVERY job that succeeded in it (in the hot-key scenario the hot key's
  // own jobs are real work too, done by whichever worker held its head).
  const { rows } = await pool.query(
    `WITH ev AS (
       SELECT e.at, (j.partition_key IS NULL AND $4) OR (j.partition_key IS NOT NULL AND $5) AS measured
       FROM job_events e JOIN jobs j ON j.id = e.job_id
       WHERE j.payload->>'load' = $1 AND j.payload->>'tag' = $2 AND e.event = 'succeeded'
     ), w AS (SELECT max(at) AS end_at FROM ev WHERE measured)
     SELECT extract(epoch FROM w.end_at - $3::timestamptz) AS span,
            (SELECT count(*)::int FROM ev WHERE ev.at <= w.end_at) AS all_done
     FROM w`,
    [RUN, tag, t[0].start, measured(0, false), measured(1, true)]
  );
  const span = Number(rows[0].span);
  return { done, target, span, rate: rows[0].all_done / span, allDone: rows[0].all_done };
}

async function claimLatency(pool: Pool, store: PostgresStore, s: Scenario, idx: number) {
  const tag = `cl${idx}`;
  await seed(pool, tag, s, -1000);
  const held = await store.claim("probe-held", 60_000);
  const times: number[] = [];
  for (let i = 0; i < 30; i++) {
    const t0 = process.hrtime.bigint();
    const j = await store.claim("probe", 60_000);
    times.push(Number(process.hrtime.bigint() - t0) / 1e6);
    if (j) await store.complete(j.id, "probe");
  }
  if (held) await store.complete(held.id, "probe-held");
  await pool.query(
    `UPDATE jobs SET status = 'cancelled', last_error = 'load test: probe leftovers'
     WHERE payload->>'load' = $1 AND status IN ('pending', 'claimed')`, [RUN]);
  times.sort((a, b) => a - b);
  return { p50: times[15], p95: times[28] };
}

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  await requireEmptyQueue(pool);
  console.log(`load test ${RUN}: ${W} workers, ${N} jobs per group, no-op handler\n`);

  try {
    for (const [i, s] of SCENARIOS.entries()) {
      const tp = await throughput(pool, s, i);
      const cl = await claimLatency(pool, store, s, i);
      const line =
        `${s.name.padEnd(44)} ${tp.rate.toFixed(0).padStart(6)} jobs/s` +
        `   (${tp.allDone} jobs in ${tp.span.toFixed(2)}s)` +
        `   claim() p50 ${cl.p50.toFixed(1)}ms p95 ${cl.p95.toFixed(1)}ms`;
      console.log(line);
    }
  } finally {
    await killAll();
    if (!KEEP) {
      const { rowCount } = await pool.query(`DELETE FROM jobs WHERE payload->>'load' = $1`, [RUN]);
      console.log(`\ndeleted ${rowCount} load-test jobs (and their history)`);
    }
    await pool.end();
  }
}

main().catch(async (err) => {
  console.error(err);
  await killAll();
  process.exit(1);
});
