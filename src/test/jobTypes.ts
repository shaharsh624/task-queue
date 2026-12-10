import fs from "fs";
import http from "http";
import { AddressInfo } from "net";
import os from "os";
import path from "path";
import { Pool } from "pg";
import { runJobType } from "../executors";
import { ConfigError, validateConfig } from "../executors/validate";
import { HandlerContext } from "../handlers";
import { Job, JobTypeKind, NewJobTypeDef } from "../job/types";
import { PostgresStore } from "../store/postgresStore";
import { createChecker, DB_URL, kill, killAll, requireEmptyQueue, startProcess, superviseWorker, waitFor } from "./harness";

// Phase 9 proof: job types as data, and the five executor kinds.
//
//   A. results + job types: a code handler's return value is stored;
//      type defaults apply; a paused type isn't claimed (and a paused
//      keyed head still holds its key); an edit reaches jobs that haven't
//      run yet; the type's timeout aborts a run.
//   B. http: templates + secrets + url filter; 503 retried; 404 terminal;
//      a missing payload field is terminal; forced duplicate delivery
//      (worker killed mid-request) re-sends with the SAME Idempotency-Key.
//   C. email (Mailpit): delivered once with a stable Message-ID; 10
//      concurrent runs of one job send ONE message; SMTP down = retried.
//   D. script: stdin/argv/env contract, secrets not inherited, no shell;
//      exit 64 terminal, other codes retried; a timeout kills the whole
//      process tree; "../" can't escape the scripts folder.
//   E. sql: queue connection is exactly-once (10 concurrent runs credit
//      once); syntax error terminal; read-only connection refuses writes;
//      unknown connection terminal.
//   F. fanout: children created once (2 concurrent runs of the parent ->
//      N children, not 2N), linked to the parent, run in order under a
//      partition key; unknown child type / non-list items terminal.
//
// Needs: migrations 0010 + 0011 (and 0005 for demo_accounts), Mailpit
// (docker compose up -d), no other workers, an empty queue.
//
// Usage:
//   npx ts-node src/test/jobTypes.ts

const checker = createChecker();
const { check } = checker;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const FIXTURES = path.resolve(__dirname, "fixtures");
const SCRIPTS_DIR = path.join(FIXTURES, "scripts");
const QUERIES_DIR = path.join(FIXTURES, "queries");
const MAILPIT = process.env.MAILPIT_URL ?? "http://localhost:8025";
const SECRET = "s3cret-token";
process.env.SCRIPTS_DIR = SCRIPTS_DIR; // for the in-process executor runs
process.env.QUERIES_DIR = QUERIES_DIR;
// The mock server is on 127.0.0.1, which the http destination policy
// (Phase 10) refuses unless listed exactly. Inherited by the workers.
process.env.HTTP_ALLOWED_HOSTS = "127.0.0.1";

// ---- mock downstream HTTP service ----

interface Seen {
  path: string;
  method: string;
  query: Record<string, string>;
  headers: Record<string, string | undefined>;
  body: unknown;
}

function startMock() {
  const seen: Seen[] = [];
  const counts = new Map<string, number>();
  const held: http.ServerResponse[] = [];
  const server = http.createServer((req, res) => {
    let raw = "";
    req.on("data", (c) => (raw += c));
    req.on("end", () => {
      const url = new URL(req.url ?? "/", "http://mock");
      let body: unknown = raw;
      try {
        body = raw ? JSON.parse(raw) : null;
      } catch {
        /* text */
      }
      const s: Seen = {
        path: url.pathname,
        method: req.method ?? "",
        query: Object.fromEntries(url.searchParams),
        headers: {
          authorization: req.headers.authorization,
          "idempotency-key": req.headers["idempotency-key"] as string | undefined,
          "content-type": req.headers["content-type"],
        },
        body,
      };
      seen.push(s);
      const key = `${url.pathname}|${s.headers["idempotency-key"]}`;
      const n = (counts.get(key) ?? 0) + 1;
      counts.set(key, n);
      const json = (status: number, v: unknown) => {
        res.writeHead(status, { "content-type": "application/json" });
        res.end(JSON.stringify(v));
      };
      if (url.pathname === "/echo" || url.pathname === "/record") return json(200, s);
      if (url.pathname === "/flaky") return n === 1 ? json(503, { error: "try later" }) : json(200, { ok: true, n });
      if (url.pathname.startsWith("/status/")) return json(Number(url.pathname.split("/")[2]), { error: "nope" });
      if (url.pathname === "/slow") return void setTimeout(() => json(200, { slow: true }), 3000);
      if (url.pathname === "/hang-once") {
        if (n === 1) return void held.push(res); // never answered: the worker dies waiting
        return json(200, { ok: true, n });
      }
      json(404, { error: "no such mock route" });
    });
  });
  const sockets = new Set<import("net").Socket>();
  server.on("connection", (s) => (sockets.add(s), s.on("close", () => sockets.delete(s))));
  return new Promise<{ url: string; seen: Seen[]; close: () => Promise<void> }>((resolve) =>
    server.listen(0, "127.0.0.1", () =>
      resolve({
        url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
        seen,
        close: () => {
          held.forEach((r) => r.destroy());
          sockets.forEach((s) => s.destroy());
          return new Promise((r) => server.close(() => r()));
        },
      })
    )
  );
}

async function mailpitSearch(subject: string): Promise<any[]> {
  const res = await fetch(`${MAILPIT}/api/v1/search?query=${encodeURIComponent(`subject:"${subject}"`)}`);
  return ((await res.json()) as { messages: any[] }).messages ?? [];
}

function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  await requireEmptyQueue(pool);
  try {
    await fetch(`${MAILPIT}/api/v1/info`);
  } catch {
    console.error(`Mailpit is not reachable at ${MAILPIT}: run docker compose up -d`);
    process.exit(1);
  }

  const T = `jt${Date.now().toString(36)}`;
  const mock = await startMock();
  const typeName = (s: string) => `${T}.${s}`;
  const define = async (suffix: string, kind: JobTypeKind, config: Record<string, unknown>, extra: Partial<NewJobTypeDef> = {}) => {
    validateConfig(kind, config); // the same gate the API applies
    return store.upsertJobType({ name: typeName(suffix), kind, config, timeoutMs: 10_000, ...extra });
  };
  const enqueue = (suffix: string, payload: unknown = {}, extra: Record<string, unknown> = {}) =>
    store.enqueue({ jobType: typeName(suffix), payload, ...extra });
  const settled = (id: string, ms = 30_000) =>
    waitFor(store, id, (j) => j.status === "succeeded" || j.status === "dead_letter", ms);
  const balance = async (id: string) =>
    Number((await pool.query(`SELECT balance FROM demo_accounts WHERE id = $1`, [id])).rows[0].balance);
  const openAccount = async (suffix: string) => {
    const id = `${T}-${suffix}`;
    await pool.query(`INSERT INTO demo_accounts (id) VALUES ($1)`, [id]);
    return id;
  };
  // A job the test process runs executors against directly (no worker).
  // Cancelled at once, so no worker picks it up; effects key off its id.
  const hostJob = async (payload: unknown): Promise<Job> => {
    const j = await store.enqueue({ jobType: "example.job", payload });
    await store.cancel(j.id);
    return { ...j, payload, attempts: 1 };
  };
  const ctxFor = (job: Job): HandlerContext => ({
    jobId: job.id,
    attempt: 1,
    maxAttempts: 1,
    signal: new AbortController().signal,
    once: (n, a) => store.runEffectOnce(job.id, n, a),
    effectKey: (n) => `${job.id}:${n}`,
  });
  const deps = { jobTypeExists: async (n: string) => (await store.getJobType(n)) !== null };

  const workerEnv = {
    LEASE_DURATION_MS: "3000",
    POLL_INTERVAL_MS: "50",
    PROCESS_TIME_MS: "50",
    JOB_TYPE_CACHE_MS: "200",
    SCRIPTS_DIR,
    QUERIES_DIR,
    SMTP_URL: "smtp://localhost:1025",
    TQ_SECRET_TEST_TOKEN: SECRET,
    TQ_SQL_OTHER: DB_URL,
  };
  const reaper = startProcess("reaper", "src/reaper.ts", { REAPER_INTERVAL_MS: "300" });
  let worker = superviseWorker("worker", workerEnv, ["./src/test/testHandlers.ts"]);
  const pidFile = path.join(os.tmpdir(), `${T}-hang-pids.json`);

  try {
    // ---- types used below ----
    await define("echo", "http", {
      method: "POST",
      url: `${mock.url}/echo?q={{payload.q | url}}`,
      headers: { Authorization: "Bearer {{secret.TEST_TOKEN}}" },
      body: { to: "{{payload.to}}", n: "{{payload.n}}", note: "for {{payload.to}}" },
    });
    await define("flaky", "http", { url: `${mock.url}/flaky` });
    await define("notfound", "http", { url: `${mock.url}/status/404` });
    await define("hang-once", "http", { url: `${mock.url}/hang-once` });
    await define("timeout", "http", { method: "GET", url: `${mock.url}/slow` }, { timeoutMs: 500, defaultMaxAttempts: 2 });
    await define("defaults", "code", {}, { defaultPriority: 7, defaultMaxAttempts: 3 });
    await define("paused", "http", { url: `${mock.url}/echo` }, { paused: true });
    await define("after", "http", { url: `${mock.url}/echo` });
    await define("edit", "http", { method: "GET", url: `${mock.url}/echo?v=1` }, { paused: true });
    await define("email", "email", {
      to: "{{payload.to}}",
      subject: "{{payload.subject}}",
      text: "Hello {{payload.name}}, job {{job.id}}",
    });
    await define("script-echo", "script", {
      script: "echo.js",
      args: ["{{payload.word}}", "literal"],
      env: { TOKEN: "{{secret.TEST_TOKEN}}" },
    });
    await define("exit64", "script", { script: "exit.js", args: ["64"] });
    await define("exit3", "script", { script: "exit.js", args: ["3"] }, { defaultMaxAttempts: 2 });
    await define("hang", "script", { script: "hang.js", args: ["{{payload.pidFile}}"] }, { timeoutMs: 1500, defaultMaxAttempts: 1 });
    await define("credit", "sql", { query: "credit.sql", params: ["{{payload.account}}", "{{payload.amount}}"] });
    await define("bad-sql", "sql", { query: "bad.sql" });
    await define("ro-credit", "sql", {
      query: "credit.sql",
      params: ["{{payload.account}}", "{{payload.amount}}"],
      connection: "other",
      readOnly: true,
    });
    await define("no-conn", "sql", { query: "bad.sql", connection: "nope" });
    await define("child", "http", { url: `${mock.url}/record`, body: { i: "{{payload.i}}", n: "{{payload.n}}" } });
    await define("child-paused", "http", { url: `${mock.url}/record` }, { paused: true });
    await define("fan", "fanout", {
      jobType: typeName("child"),
      items: "{{payload.items}}",
      payload: { i: "{{index}}", n: "{{item}}" },
      partitionKey: "fan:{{job.id}}",
    });
    await define("fan-paused", "fanout", { jobType: typeName("child-paused"), items: "{{payload.items}}" });
    await define("fan-unknown", "fanout", { jobType: `${T}.does-not-exist`, items: [1, 2] });
    await define("fan-notlist", "fanout", { jobType: typeName("child"), items: "{{payload.items}}" });

    // Slow (backoff) cases first, so their waits overlap the rest.
    const flaky = await enqueue("flaky");
    const timeoutJob = await enqueue("timeout");
    const exit3 = await enqueue("exit3");

    // ------------------------------------------------------------ A
    console.log("A. results and job types");
    const ret = await store.enqueue({ jobType: "test.returns", payload: { hello: "world" } });
    const retJ = await settled(ret.id);
    check(
      "a code handler's return value is stored as the job's result",
      retJ?.status === "succeeded" && JSON.stringify(retJ.result) === JSON.stringify({ echo: { hello: "world" }, attempt: 1 }),
      retJ?.result
    );

    const d1 = await enqueue("defaults");
    const d2 = await enqueue("defaults", {}, { priority: 1, maxAttempts: 9 });
    check("type defaults apply when the caller omits them (priority 7, maxAttempts 3)", d1.priority === 7 && d1.maxAttempts === 3, d1);
    check("explicit values beat the type's defaults", d2.priority === 1 && d2.maxAttempts === 9, d2);
    await store.cancel(d1.id);
    await store.cancel(d2.id);

    const pk = `${T}-pk`;
    const pausedJob = await enqueue("paused", {}, { partitionKey: pk });
    const blocked = await enqueue("after", {}, { partitionKey: pk });
    const free = await enqueue("after");
    await settled(free.id, 10_000);
    await sleep(800);
    const pj = await store.getById(pausedJob.id);
    const bj = await store.getById(blocked.id);
    check("a paused type's job is not claimed (pending, 0 attempts)", pj?.status === "pending" && pj.attempts === 0, pj);
    check("...while other work keeps running", (await store.getById(free.id))?.status === "succeeded");
    check("...and, as head of its key, it holds the key (newer job waits)", bj?.status === "pending" && bj.attempts === 0, bj);
    await store.setJobTypePaused(typeName("paused"), false);
    const pjDone = await settled(pausedJob.id);
    const bjDone = await settled(blocked.id);
    const firstClaims = await pool.query(
      `SELECT job_id FROM job_events WHERE job_id = ANY($1) AND event = 'claimed' ORDER BY id`,
      [[pausedJob.id, blocked.id]]
    );
    check(
      "resumed: both run, the paused head first",
      pjDone?.status === "succeeded" && bjDone?.status === "succeeded" && firstClaims.rows[0]?.job_id === pausedJob.id,
      firstClaims.rows
    );

    const editJob = await enqueue("edit");
    await define("edit", "http", { method: "GET", url: `${mock.url}/echo?v=2` }, { paused: true });
    await store.setJobTypePaused(typeName("edit"), false);
    const editDone = await settled(editJob.id);
    check(
      "a type edit applies to jobs that haven't run yet (ran with v=2)",
      (editDone?.result as any)?.body?.query?.v === "2",
      editDone?.result
    );

    const orphan = await store.enqueue({ jobType: `${T}.nothing`, payload: {} });
    const orphanJ = await settled(orphan.id);
    check(
      "no handler and no type row: dead-lettered on attempt 1",
      orphanJ?.status === "dead_letter" && orphanJ.attempts === 1 && /no handler registered/.test(orphanJ.lastError ?? ""),
      orphanJ
    );

    // ------------------------------------------------------------ B
    console.log("B. http");
    const e1 = await enqueue("echo", { to: "ada@example.com", n: 5, q: "a b&c" });
    const e1J = await settled(e1.id);
    const r = (e1J?.result ?? {}) as any;
    const got = r.body ?? {};
    check("http 200: job succeeds with status + parsed body as result", e1J?.status === "succeeded" && r.status === 200, e1J);
    check(
      "body template filled; a whole-placeholder keeps its type (n stays a number)",
      got.body?.to === "ada@example.com" && got.body?.n === 5 && got.body?.note === "for ada@example.com",
      got.body
    );
    check("secret filled from the worker's TQ_SECRET_ env", got.headers?.authorization === `Bearer ${SECRET}`, got.headers);
    check("url filter encodes the query value", got.query?.q === "a b&c", got.query);
    check("Idempotency-Key is <jobId>:http", got.headers?.["idempotency-key"] === `${e1.id}:http`, got.headers);

    const nf = await enqueue("notfound");
    const nfJ = await settled(nf.id);
    check(
      "http 404: terminal, dead-lettered on attempt 1",
      nfJ?.status === "dead_letter" && nfJ.attempts === 1 && /returned 404/.test(nfJ.lastError ?? ""),
      nfJ
    );

    const missing = await enqueue("echo", { n: 1, q: "x" });
    const missingJ = await settled(missing.id);
    check(
      "missing payload field: terminal template error",
      missingJ?.status === "dead_letter" && missingJ.attempts === 1 && /payload\.to/.test(missingJ.lastError ?? ""),
      missingJ?.lastError
    );

    // ------------------------------------------------------------ C
    console.log("C. email");
    const subject = `${T} welcome`;
    const m1 = await enqueue("email", { to: "grace@example.com", subject, name: "Grace" });
    const m1J = await settled(m1.id);
    const msgs = await mailpitSearch(subject);
    check("email job succeeds", m1J?.status === "succeeded", m1J);
    check("Mailpit received exactly one message, to the templated address", msgs.length === 1 && msgs[0].To?.[0]?.Address === "grace@example.com", msgs);
    check("Message-ID is stable: <jobId>.email@taskqueue.local", msgs[0]?.MessageID === `${m1.id}.email@taskqueue.local`, msgs[0]?.MessageID);

    const subject2 = `${T} concurrent`;
    const emailDef = (await store.getJobType(typeName("email")))!;
    const mailHost = await hostJob({ to: "linus@example.com", subject: subject2, name: "Linus" });
    const mailRuns = await Promise.all(Array.from({ length: 10 }, () => runJobType(emailDef, mailHost, ctxFor(mailHost), deps)));
    await sleep(500);
    check(
      "10 concurrent deliveries of one email job: 1 send, 9 replays",
      mailRuns.filter((x: any) => !x.replayed).length === 1,
      mailRuns.map((x: any) => x.replayed)
    );
    check("...and Mailpit has exactly one message", (await mailpitSearch(subject2)).length === 1);

    // ------------------------------------------------------------ D
    console.log("D. script");
    const word = "a & echo pwned > x.txt";
    const s1 = await enqueue("script-echo", { word, n: 1 });
    const s1J = await settled(s1.id);
    const out = ((s1J?.result as any)?.output ?? {}) as any;
    check("script exit 0: succeeds, stdout parsed as the result", s1J?.status === "succeeded" && out.stdin?.word === word, s1J);
    // (jsonb doesn't keep key order, so compare fields, not strings)
    check("payload arrives on stdin as JSON", out.stdin?.word === word && out.stdin?.n === 1 && Object.keys(out.stdin).length === 2, out.stdin);
    check("args are passed verbatim, no shell (one argument, not a command)", out.argv?.[0] === word && out.argv?.[1] === "literal", out.argv);
    check("type env is filled (secret passed explicitly)", out.token === SECRET, out.token);
    check("worker secrets and DATABASE_URL are NOT inherited", out.leakedSecret === null && out.leakedDbUrl === null, out);
    check("TQ_EFFECT_KEY is <jobId>:script", out.effectKey === `${s1.id}:script` && out.jobId === s1.id, out);

    const x64 = await enqueue("exit64");
    const x64J = await settled(x64.id);
    check(
      "exit 64: terminal, dead-lettered on attempt 1 with stderr in the error",
      x64J?.status === "dead_letter" && x64J.attempts === 1 && /exited with 64: exiting with 64/.test(x64J.lastError ?? ""),
      x64J?.lastError
    );

    const hang = await enqueue("hang", { pidFile });
    const hangJ = await settled(hang.id);
    let pids: { child: number; grandchild: number } | null = null;
    try {
      pids = JSON.parse(fs.readFileSync(pidFile, "utf8"));
    } catch {
      /* checked below */
    }
    await sleep(500);
    check("timeout: the run is failed with a timeout error", hangJ?.status === "dead_letter" && /timed out after 1500ms/.test(hangJ.lastError ?? ""), hangJ?.lastError);
    check("the script really started (pids recorded)", pids !== null, pids);
    check("...and the timeout killed the script", pids !== null && !alive(pids.child), pids);
    check("...AND its grandchild (whole tree, no orphans)", pids !== null && !alive(pids.grandchild), pids);

    // Bypass the API's validation, as if the row had been written by hand.
    await pool.query(`INSERT INTO job_types (name, kind, config) VALUES ($1, 'script', $2)`, [
      typeName("escape"),
      JSON.stringify({ script: "../escape.js" }),
    ]);
    await pool.query(`INSERT INTO job_types (name, kind, config) VALUES ($1, 'script', $2)`, [
      typeName("escape2"),
      JSON.stringify({ script: "escape.js" }),
    ]);
    const esc = await enqueue("escape");
    const esc2 = await enqueue("escape2");
    const escJ = await settled(esc.id);
    const esc2J = await settled(esc2.id);
    check(
      "'../escape.js' is refused at run time (terminal, never executed)",
      escJ?.status === "dead_letter" && escJ.attempts === 1 && escJ.result === null,
      escJ
    );
    check(
      "a script outside the folder can't be named directly either",
      esc2J?.status === "dead_letter" && /not found in the scripts folder/.test(esc2J.lastError ?? ""),
      esc2J?.lastError
    );
    let refused = false;
    try {
      validateConfig("script", { script: "../escape.js" });
    } catch (err) {
      refused = err instanceof ConfigError;
    }
    check("...and the API-side validation refuses it at save time", refused);

    // ------------------------------------------------------------ E
    console.log("E. sql");
    const acct1 = await openAccount("E1");
    const c1 = await enqueue("credit", { account: acct1, amount: 100 });
    const c1J = await settled(c1.id);
    check(
      "queue connection: query runs, rows are the result",
      // balance is numeric, which pg returns as a string
      c1J?.status === "succeeded" && Number((c1J.result as any)?.rows?.[0]?.balance) === 100 && (await balance(acct1)) === 100,
      c1J?.result
    );

    const acct2 = await openAccount("E2");
    const creditDef = (await store.getJobType(typeName("credit")))!;
    const sqlHost = await hostJob({ account: acct2, amount: 50 });
    const sqlRuns = await Promise.all(Array.from({ length: 10 }, () => runJobType(creditDef, sqlHost, ctxFor(sqlHost), deps)));
    check("10 concurrent deliveries of one sql job: exactly one applies", sqlRuns.filter((x: any) => !x.replayed).length === 1, sqlRuns.map((x: any) => x.replayed));
    check("...balance credited once (50, not 500)", (await balance(acct2)) === 50, await balance(acct2));

    const bad = await enqueue("bad-sql");
    const badJ = await settled(bad.id);
    check("syntax error: terminal (SQLSTATE 42601)", badJ?.status === "dead_letter" && badJ.attempts === 1 && /42601/.test(badJ.lastError ?? ""), badJ?.lastError);

    const acct3 = await openAccount("E3");
    const ro = await enqueue("ro-credit", { account: acct3, amount: 10 });
    const roJ = await settled(ro.id);
    check(
      "read-only external connection refuses a write: terminal (25006), balance unchanged",
      roJ?.status === "dead_letter" && /25006/.test(roJ.lastError ?? "") && (await balance(acct3)) === 0,
      roJ?.lastError
    );

    const nc = await enqueue("no-conn");
    const ncJ = await settled(nc.id);
    check("unconfigured connection: terminal", ncJ?.status === "dead_letter" && /TQ_SQL_NOPE/.test(ncJ.lastError ?? ""), ncJ?.lastError);

    // ------------------------------------------------------------ F
    console.log("F. fanout");
    const fan = await enqueue("fan", { items: ["a", "b", "c", "d", "e"] });
    const fanJ = await settled(fan.id);
    const kids = await store.listChildJobs(fan.id, 50);
    const kidsDone = await Promise.all(kids.jobs.map((k) => settled(k.id)));
    const recorded = mock.seen.filter((s) => s.path === "/record" && kids.jobs.some((k) => s.headers["idempotency-key"] === `${k.id}:http`));
    check("parent succeeds; result says 5 children", fanJ?.status === "succeeded" && (fanJ.result as any)?.children === 5, fanJ?.result);
    check("5 children linked to the parent", kids.total === 5 && kids.jobs.every((k) => k.parentJobId === fan.id), kids.total);
    check("children got their templated payloads", kids.jobs.map((k) => (k.payload as any).n).join("") === "abcde", kids.jobs.map((k) => k.payload));
    check("all children ran", kidsDone.every((k) => k?.status === "succeeded"), kidsDone.map((k) => k?.status));
    check(
      "keyed by parent: children ran one at a time, in item order",
      recorded.map((s) => (s.body as any).n).join("") === "abcde",
      recorded.map((s) => s.body)
    );

    const fanDef = (await store.getJobType(typeName("fan-paused")))!;
    const fanHost = await hostJob({ items: [1, 2, 3, 4] });
    const fanRuns = await Promise.all([1, 2].map(() => runJobType(fanDef, fanHost, ctxFor(fanHost), deps)));
    const hostKids = await store.listChildJobs(fanHost.id, 50);
    check("2 concurrent deliveries of one fanout: 4 children, not 8", hostKids.total === 4, hostKids.total);
    check("...one created them, the other replayed", fanRuns.filter((x: any) => !x.replayed).length === 1, fanRuns);

    const fu = await enqueue("fan-unknown");
    const fn = await enqueue("fan-notlist", { items: "nope" });
    const fuJ = await settled(fu.id);
    const fnJ = await settled(fn.id);
    check("unknown child type: terminal, no children", fuJ?.status === "dead_letter" && (await store.listChildJobs(fu.id, 1)).total === 0, fuJ?.lastError);
    check("items not a list: terminal", fnJ?.status === "dead_letter" && /must be a list/.test(fnJ.lastError ?? ""), fnJ?.lastError);

    // ------------------------------------------------ slow cases (backoff)
    console.log("retries and timeouts");
    const flakyJ = await settled(flaky.id);
    check("http 503 then 200: retried, succeeds on attempt 2", flakyJ?.status === "succeeded" && flakyJ.attempts === 2, flakyJ);
    const timeoutJ = await settled(timeoutJob.id);
    check(
      "type timeout (500ms) on a 3s response: retryable, dead-letters after 2 attempts",
      timeoutJ?.status === "dead_letter" && timeoutJ.attempts === 2 && /timed out after 500ms/.test(timeoutJ.lastError ?? ""),
      timeoutJ
    );
    const exit3J = await settled(exit3.id);
    check("script exit 3: retryable, dead-letters after 2 attempts", exit3J?.status === "dead_letter" && exit3J.attempts === 2, exit3J);

    // ------------------------------------------------ forced duplicate delivery
    console.log("duplicate delivery (worker killed mid-request)");
    const dup = await enqueue("hang-once");
    const deadline = Date.now() + 10_000;
    while (!mock.seen.some((s) => s.path === "/hang-once") && Date.now() < deadline) await sleep(50);
    await worker.killCurrent();
    const dupJ = await settled(dup.id);
    const dupReqs = mock.seen.filter((s) => s.path === "/hang-once");
    check("job succeeds after the crash (attempt 2)", dupJ?.status === "succeeded" && dupJ.attempts === 2, dupJ);
    check(
      "the request was sent twice, with the SAME Idempotency-Key",
      dupReqs.length === 2 && dupReqs.every((s) => s.headers["idempotency-key"] === `${dup.id}:http`),
      dupReqs.map((s) => s.headers["idempotency-key"])
    );

    // ------------------------------------------------ SMTP down
    console.log("SMTP unreachable");
    await worker.stop();
    worker = superviseWorker("worker-nosmtp", { ...workerEnv, SMTP_URL: "smtp://127.0.0.1:1" }, []);
    const down = await enqueue("email", { to: "x@example.com", subject: `${T} down`, name: "X" }, { maxAttempts: 2 });
    const downJ = await settled(down.id);
    check(
      "connection refused: retryable (2 attempts), then dead-lettered",
      downJ?.status === "dead_letter" && downJ.attempts === 2 && /ECONNREFUSED|connect/i.test(downJ.lastError ?? ""),
      downJ
    );
    check("...and nothing was recorded as sent", (await mailpitSearch(`${T} down`)).length === 0);
  } finally {
    await worker.stop();
    await kill(reaper);
    await mock.close();
    await pool.query(
      `UPDATE jobs SET status = 'cancelled', last_error = 'jobTypes test cleanup'
       WHERE status IN ('pending', 'claimed') AND (job_type LIKE $1 OR job_type = 'example.job' AND payload::text LIKE $2)`,
      [`${T}.%`, `%${T}%`]
    );
    await pool.query(`DELETE FROM job_types WHERE name LIKE $1`, [`${T}.%`]);
    try {
      const p = JSON.parse(fs.readFileSync(pidFile, "utf8"));
      for (const pid of [p.child, p.grandchild]) if (alive(pid)) process.kill(pid, "SIGKILL");
      fs.unlinkSync(pidFile);
    } catch {
      /* nothing left */
    }
    await pool.end();
  }

  const failures = checker.failures;
  console.log(failures === 0 ? "\nPASS: Phase 9 job types verified." : `\nFAIL: ${failures} check(s) failed.`);
  process.exitCode = failures === 0 ? 0 : 1;
}

main()
  .catch((err) => {
    console.error("jobTypes test crashed:", err);
    process.exitCode = 1;
  })
  .finally(killAll);
