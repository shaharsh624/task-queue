import { Pool } from "pg";
import { generateApiKey } from "../api/auth";
import { PostgresStore } from "../store/postgresStore";

// End-to-end check of the Phase 2.5 HTTP API against a running server
// and the real database. Every check here can fail; the run exits 1 if
// any does.
//
// Run with NO workers running: the dead-letter check claims its own job
// directly through the store, and a live worker could grab it first.
//
// Since Phase 10 the API needs a key: the test makes itself a temporary
// admin key through the store and deletes it at the end. The full
// route/role matrix is src/test/auth.ts; this only checks the basics
// against the real server.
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

let authHeader: Record<string, string> = {};

async function call(method: string, path: string, body?: unknown, rawBody?: string) {
  const res = await fetch(`${API}${path}`, {
    method,
    headers: {
      ...authHeader,
      ...(body !== undefined || rawBody !== undefined ? { "content-type": "application/json" } : {}),
    },
    body: rawBody ?? (body !== undefined ? JSON.stringify(body) : undefined),
  });
  const json: any = await res.json().catch(() => null);
  return { status: res.status, json };
}

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  const tag = `smoke-${Date.now()}`;

  console.log("auth (Phase 10)");
  check("health is 200 without a key", (await call("GET", "/api/health")).status === 200);
  check("stats without a key -> 401", (await call("GET", "/api/stats")).status === 401);
  const k = generateApiKey();
  const testKey = await store.createApiKey({ name: `${tag}-admin`, role: "admin", keyHash: k.keyHash, keyPrefix: k.keyPrefix });
  authHeader = { authorization: `Bearer ${k.key}` };
  const me = await call("GET", "/api/whoami");
  check("whoami with the test key -> admin", me.status === 200 && me.json?.role === "admin", me.json);

  console.log("basics");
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

  // Since Phase 9 the API only accepts known job types: register the
  // ones this test enqueues (kind 'code', like a code handler would be).
  for (const t of ["basic", "idem", "part", "race", "delayed", "dlq"]) {
    await call("PUT", `/api/job-types/${tag}.${t}`, { kind: "code" });
  }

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

  console.log("partition key (Phase 8)");
  check("non-string partitionKey -> 400", (await call("POST", "/api/jobs", { jobType: "x", partitionKey: 42 })).status === 400);
  const p1 = await call("POST", "/api/jobs", { jobType: `${tag}.part`, partitionKey: `${tag}-acct` });
  const p2 = await call("POST", "/api/jobs", { jobType: `${tag}.part`, partitionKey: `${tag}-acct` });
  check("partitionKey round-trips with increasing partitionSeq",
    p1.status === 201 && p1.json?.partitionKey === `${tag}-acct` && p2.json?.partitionSeq > p1.json?.partitionSeq,
    [p1.json?.partitionSeq, p2.json?.partitionSeq]);
  check("unkeyed job has null partition fields", created.json?.partitionKey === null && created.json?.partitionSeq === null);
  await call("POST", `/api/jobs/${p1.json.id}/cancel`);
  await call("POST", `/api/jobs/${p2.json.id}/cancel`);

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

  console.log("delayed jobs");
  const delayed = await call("POST", "/api/jobs", { jobType: `${tag}.delayed`, delayMs: 60_000 });
  check(
    "delayMs -> 201, run_at = created_at + delay (DB clock)",
    delayed.status === 201 &&
      new Date(delayed.json.runAt).getTime() - new Date(delayed.json.createdAt).getTime() === 60_000,
    delayed.json
  );
  await call("POST", `/api/jobs/${delayed.json.id}/cancel`);
  check(
    "runAt and delayMs together -> 400",
    (await call("POST", "/api/jobs", { jobType: "x", delayMs: 5, runAt: new Date().toISOString() })).status === 400
  );

  console.log("schedules");
  const sname = `${tag}-sched`;
  const badCron = await call("PUT", `/api/schedules/${sname}`, { cronExpr: "61 * * * *", jobType: "example.job" });
  check("invalid cron -> 400 with the parser's reason", badCron.status === 400 && /61/.test(badCron.json?.error), badCron.json);
  const badTz = await call("PUT", `/api/schedules/${sname}`, { cronExpr: "* * * * *", timezone: "Mars/Olympus", jobType: "example.job" });
  check("unknown timezone -> 400", badTz.status === 400, badTz.json);
  check("bad schedule name -> 400", (await call("PUT", "/api/schedules/bad%20name!", { cronExpr: "* * * * *", jobType: "x" })).status === 400);
  const yearly = { cronExpr: "0 0 1 1 *", jobType: "example.job", payload: { tag } };
  const put1 = await call("PUT", `/api/schedules/${sname}`, yearly);
  check("PUT schedule -> 200, enabled, next run Jan 1", put1.status === 200 && put1.json.enabled && /-01-01T00:00:00/.test(put1.json.nextRunAt), put1.json);
  const put2 = await call("PUT", `/api/schedules/${sname}`, yearly);
  check("PUT same definition again is a no-op (same id, same next run)", put2.json?.id === put1.json.id && put2.json.nextRunAt === put1.json.nextRunAt, put2.json);
  const listedS = await call("GET", "/api/schedules");
  check("GET /api/schedules lists it", listedS.status === 200 && listedS.json.some((x: any) => x.name === sname));
  const off = await call("PATCH", `/api/schedules/${sname}`, { enabled: false });
  check("PATCH enabled=false -> disabled, next run cleared", off.status === 200 && off.json.enabled === false && off.json.nextRunAt === null, off.json);
  check("PATCH with non-boolean -> 400", (await call("PATCH", `/api/schedules/${sname}`, { enabled: "no" })).status === 400);
  check("PATCH unknown schedule -> 404", (await call("PATCH", `/api/schedules/${tag}-nope`, { enabled: true })).status === 404);
  check("DELETE -> 204", (await call("DELETE", `/api/schedules/${sname}`)).status === 204);
  check("DELETE again -> 404", (await call("DELETE", `/api/schedules/${sname}`)).status === 404);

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

  console.log("job types (Phase 9)");
  const unknown = await call("POST", "/api/jobs", { jobType: `${tag}.never-defined` });
  check("enqueue of an unknown job type -> 400 naming it", unknown.status === 400 && /unknown job type/.test(unknown.json?.error), unknown.json);
  const unknownSched = await call("PUT", `/api/schedules/${tag}-s2`, { cronExpr: "* * * * *", jobType: `${tag}.never-defined` });
  check("schedule for an unknown job type -> 400", unknownSched.status === 400, unknownSched.json);
  const badKind = await call("PUT", `/api/job-types/${tag}.x`, { kind: "ftp" });
  check("unknown kind -> 400", badKind.status === 400, badKind.json);
  const badCfg = await call("PUT", `/api/job-types/${tag}.x`, { kind: "http", config: { url: "ftp://nope", method: "BREW" } });
  check(
    "invalid http config -> 400 listing every problem",
    badCfg.status === 400 && Array.isArray(badCfg.json?.problems) && badCfg.json.problems.length === 2,
    badCfg.json
  );
  const traversal = await call("PUT", `/api/job-types/${tag}.x`, { kind: "script", config: { script: "../escape.js" } });
  check("script path outside the scripts folder -> 400", traversal.status === 400, traversal.json);
  const badPlaceholder = await call("PUT", `/api/job-types/${tag}.x`, { kind: "http", config: { url: "https://x.test/{{env.HOME}}" } });
  check("unknown template root -> 400 at save time", badPlaceholder.status === 400 && /env\.HOME/.test(badPlaceholder.json?.error), badPlaceholder.json);
  check("bad type name -> 400", (await call("PUT", "/api/job-types/bad%20name!", { kind: "code" })).status === 400);

  const typeName = `${tag}.hook`;
  const defined = await call("PUT", `/api/job-types/${typeName}`, {
    kind: "http",
    config: { url: "https://example.test/hook/{{payload.id}}", body: { id: "{{payload.id}}" } },
    description: "smoke",
    defaultPriority: 4,
    defaultMaxAttempts: 2,
    timeoutMs: 1500,
  });
  check(
    "PUT a valid http type -> 200 with its defaults",
    defined.status === 200 && defined.json?.kind === "http" && defined.json.defaultPriority === 4 && defined.json.timeoutMs === 1500,
    defined.json
  );
  check("GET /api/job-types lists it", (await call("GET", "/api/job-types")).json?.some((t: any) => t.name === typeName));
  check("GET /api/job-types/:name returns it", (await call("GET", `/api/job-types/${typeName}`)).json?.name === typeName);
  const catalog = await call("GET", "/api/job-types-catalog");
  check(
    "catalog lists kinds, the example script and the example query",
    catalog.json?.kinds?.includes("fanout") && catalog.json.scripts?.includes("hello.js") && catalog.json.queries?.includes("jobs-by-status.sql"),
    catalog.json
  );
  const typed = await call("POST", "/api/jobs", { jobType: typeName, payload: { id: 1 } });
  check(
    "enqueue without priority/maxAttempts gets the type's defaults",
    typed.status === 201 && typed.json?.priority === 4 && typed.json.maxAttempts === 2 && typed.json.result === null,
    typed.json
  );
  const kids = await call("GET", `/api/jobs/${typed.json.id}/children`);
  check("GET /api/jobs/:id/children -> empty page for a non-fanout job", kids.status === 200 && kids.json?.total === 0, kids.json);
  await call("POST", `/api/jobs/${typed.json.id}/cancel`);
  const paused = await call("PATCH", `/api/job-types/${typeName}`, { paused: true });
  check("PATCH paused=true -> paused", paused.status === 200 && paused.json?.paused === true, paused.json);
  check("PATCH with non-boolean -> 400", (await call("PATCH", `/api/job-types/${typeName}`, { paused: "yes" })).status === 400);
  check("DELETE type -> 204", (await call("DELETE", `/api/job-types/${typeName}`)).status === 204);
  check("...then enqueueing it -> 400", (await call("POST", "/api/jobs", { jobType: typeName })).status === 400);
  check("DELETE again -> 404", (await call("DELETE", `/api/job-types/${typeName}`)).status === 404);

  console.log("hardening (Phase 10)");
  const meta = await call("PUT", `/api/job-types/${tag}.meta`, { kind: "http", config: { url: "http://169.254.169.254/latest/meta-data/", method: "GET" } });
  check("an http type aimed at the metadata service -> 400 at save time", meta.status === 400 && /url refused/.test(meta.json?.error), meta.json);
  const retryType = await call("PUT", `/api/job-types/${tag}.retry`, { kind: "code", retryBaseMs: 250, retryMaxMs: 10_000 });
  check(
    "retryBaseMs / retryMaxMs round-trip",
    retryType.status === 200 && retryType.json?.retryBaseMs === 250 && retryType.json.retryMaxMs === 10_000,
    retryType.json
  );
  const noRetry = await call("PUT", `/api/job-types/${tag}.retry`, { kind: "code" });
  check("omitting them resets to the default (null)", noRetry.json?.retryBaseMs === null && noRetry.json.retryMaxMs === null, noRetry.json);
  const inverted = await call("PUT", `/api/job-types/${tag}.retry`, { kind: "code", retryBaseMs: 5000, retryMaxMs: 1000 });
  check("retryMaxMs < retryBaseMs -> 400", inverted.status === 400, inverted.json);
  await call("DELETE", `/api/job-types/${tag}.retry`);

  for (const t of ["basic", "idem", "part", "race", "delayed", "dlq"]) {
    await call("DELETE", `/api/job-types/${tag}.${t}`);
  }

  await pool.query(`DELETE FROM api_keys WHERE id = $1`, [testKey.id]);
  await pool.end();
  console.log(failures === 0 ? "\n✅ PASS — all API checks passed." : `\n❌ FAIL — ${failures} check(s) failed.`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error("smoke test crashed:", err);
  process.exit(1);
});
