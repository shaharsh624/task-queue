import { Pool } from "pg";
import { PostgresStore } from "../store/postgresStore";

// End-to-end check of the Phase 2.5 HTTP API against a running server
// and the real database. Every check here can fail; the run exits 1 if
// any does.
//
// Run with NO workers running: the dead-letter check claims its own job
// directly through the store, and a live worker could grab it first.
//
// Usage:
//   npx ts-node src/api/server.ts            (terminal 1)
//   npx ts-node src/test/apiSmoke.ts         (terminal 2)

const API = process.env.API_URL ?? "http://localhost:3001";
const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

let failures = 0;
function check(name: string, cond: boolean, detail?: unknown) {
  if (cond) {
    console.log(`  ok   ${name}`);
  } else {
    failures++;
    console.log(`  FAIL ${name}`, detail === undefined ? "" : JSON.stringify(detail));
  }
}

async function call(method: string, path: string, body?: unknown, rawBody?: string) {
  const res = await fetch(`${API}${path}`, {
    method,
    headers: body !== undefined || rawBody !== undefined ? { "content-type": "application/json" } : {},
    body: rawBody ?? (body !== undefined ? JSON.stringify(body) : undefined),
  });
  const json: any = await res.json().catch(() => null);
  return { status: res.status, json };
}

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  const tag = `smoke-${Date.now()}`;

  console.log("basics");
  check("health is 200", (await call("GET", "/api/health")).status === 200);
  const stats = await call("GET", "/api/stats");
  check(
    "stats has a numeric count for every status, including cancelled",
    stats.status === 200 &&
      ["pending", "claimed", "succeeded", "failed", "dead_letter", "cancelled"].every(
        (s) => typeof stats.json?.[s] === "number"
      ),
    stats.json
  );

  console.log("validation");
  check("missing jobType -> 400", (await call("POST", "/api/jobs", { payload: {} })).status === 400);
  check("malformed JSON -> 400", (await call("POST", "/api/jobs", undefined, "{nope")).status === 400);
  check("bad priority -> 400", (await call("POST", "/api/jobs", { jobType: "x", priority: 1.5 })).status === 400);
  check("non-UUID id -> 400", (await call("GET", "/api/jobs/not-a-uuid")).status === 400);
  check(
    "unknown UUID -> 404",
    (await call("GET", "/api/jobs/00000000-0000-0000-0000-000000000000")).status === 404
  );
  check("bogus status filter -> 400", (await call("GET", "/api/jobs?status=bogus")).status === 400);
  check("limit out of range -> 400", (await call("GET", "/api/jobs?limit=0")).status === 400);

  console.log("enqueue / get / list");
  const created = await call("POST", "/api/jobs", { jobType: `${tag}.basic`, payload: { n: 1 }, priority: 3 });
  check("enqueue -> 201 pending", created.status === 201 && created.json?.status === "pending", created);
  const id: string = created.json.id;
  const fetched = await call("GET", `/api/jobs/${id}`);
  check("get by id round-trips payload", fetched.json?.payload?.n === 1, fetched.json);
  const listed = await call("GET", "/api/jobs?status=pending&limit=200");
  check(
    "list?status=pending contains the new job, only pending rows, total >= page",
    listed.json?.jobs.some((j: any) => j.id === id) &&
      listed.json.jobs.every((j: any) => j.status === "pending") &&
      listed.json.total >= listed.json.jobs.length,
    { total: listed.json?.total }
  );

  console.log("idempotent enqueue");
  const key = `${tag}-key`;
  const a = await call("POST", "/api/jobs", { jobType: `${tag}.idem`, idempotencyKey: key });
  const b = await call("POST", "/api/jobs", { jobType: `${tag}.idem`, idempotencyKey: key });
  check("same idempotencyKey -> same job id", a.json?.id && a.json.id === b.json?.id, [a.json?.id, b.json?.id]);
  await call("POST", `/api/jobs/${a.json.id}/cancel`);

  console.log("cancel");
  const c1 = await call("POST", `/api/jobs/${id}/cancel`);
  check("cancel pending -> 200 cancelled", c1.status === 200 && c1.json?.status === "cancelled", c1);
  const c2 = await call("POST", `/api/jobs/${id}/cancel`);
  check("cancel again -> 409 with currentStatus", c2.status === 409 && c2.json?.currentStatus === "cancelled", c2);
  check("retry a cancelled job -> 409", (await call("POST", `/api/jobs/${id}/retry`)).status === 409);
  check(
    "cancel unknown -> 404",
    (await call("POST", "/api/jobs/00000000-0000-0000-0000-000000000000/cancel")).status === 404
  );

  console.log("cancel is atomic under concurrency");
  const race = await call("POST", "/api/jobs", { jobType: `${tag}.race` });
  const results = await Promise.all(
    Array.from({ length: 10 }, () => call("POST", `/api/jobs/${race.json.id}/cancel`))
  );
  const wins = results.filter((r) => r.status === 200).length;
  const conflicts = results.filter((r) => r.status === 409).length;
  check("10 parallel cancels -> exactly 1 x 200 and 9 x 409", wins === 1 && conflicts === 9, { wins, conflicts });

  console.log("retry dead letter");
  // Max priority so our own claim() below picks this job, not someone
  // else's pending work.
  const dl = await call("POST", "/api/jobs", { jobType: `${tag}.dlq`, maxAttempts: 1, priority: 1_000_000 });
  const claimed = await store.claim("api-smoke-test", 30_000);
  if (!claimed || claimed.id !== dl.json.id) {
    check("smoke test claimed its own job (is a worker running?)", false, { claimed: claimed?.id });
    if (claimed) await store.fail(claimed.id, "api-smoke-test", "smoke test mis-claim", true);
    // Never leave a max-priority pending job behind: it would be the
    // first thing the next run (or a real worker) claims.
    await call("POST", `/api/jobs/${dl.json.id}/cancel`);
  } else {
    await store.fail(claimed.id, "api-smoke-test", "forced terminal failure", false);
    const before = await call("GET", `/api/jobs/${dl.json.id}`);
    check("setup: job is dead_letter with attempts=1", before.json?.status === "dead_letter" && before.json.attempts === 1, before.json);

    const r1 = await call("POST", `/api/jobs/${dl.json.id}/retry`);
    check(
      "retry dead_letter -> 200 pending, attempts reset, lease cleared, last_error kept",
      r1.status === 200 &&
        r1.json?.status === "pending" &&
        r1.json.attempts === 0 &&
        r1.json.claimedBy === null &&
        r1.json.leaseExpiresAt === null &&
        r1.json.lastError === "forced terminal failure",
      r1.json
    );
    const r2 = await call("POST", `/api/jobs/${dl.json.id}/retry`);
    check("retry again -> 409 (now pending)", r2.status === 409 && r2.json?.currentStatus === "pending", r2);
    // Don't leave a max-priority job behind for real workers.
    await call("POST", `/api/jobs/${dl.json.id}/cancel`);
  }

  await pool.end();
  console.log(failures === 0 ? "\n✅ PASS — all API checks passed." : `\n❌ FAIL — ${failures} check(s) failed.`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error("smoke test crashed:", err);
  process.exit(1);
});
