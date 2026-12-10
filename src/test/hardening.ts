import { randomUUID } from "crypto";
import http from "http";
import { AddressInfo } from "net";
import os from "os";
import { Pool } from "pg";
import { runJobType } from "../executors";
import { BlockedDestinationError, checkUrl, guardedLookup, isPrivateAddress, NetPolicy } from "../executors/netPolicy";
import { ConfigError, validateConfig } from "../executors/validate";
import { HandlerContext, RetryAfterError, TerminalError } from "../handlers";
import { Job, JobTypeDef } from "../job/types";
import { PostgresStore, RETRY_AFTER_CAP_MS } from "../store/postgresStore";
import { createChecker, DB_URL, kill, killAll, requireEmptyQueue, startProcess, waitFor } from "./harness";

// Phase 10 proof: the http destination policy (SSRF guard), Retry-After,
// and per-type retry policy.
//
// A. Address classification: private/loopback/link-local/metadata and
//    IPv4-in-IPv6 forms are refused; public addresses aren't.
// B. URL rules (checkUrl): odd spellings of loopback (decimal, hex,
//    mapped IPv6), allowlist matching, wildcards that must NOT unlock a
//    private address, exact entries that do.
// C. Save time: validateConfig refuses a literal private destination,
//    accepts a templated one (only knowable at run time).
// D. Run time, in-process against two mock servers on 127.0.0.1:
//    names that RESOLVE to private addresses (this machine's hostname,
//    127.0.0.1.nip.io) are refused at connect time and nothing reaches
//    the server; every redirect hop is re-checked; a cross-origin hop
//    drops the config's headers (the secret stays with the first host);
//    303 turns POST into GET; loops end; Retry-After is parsed.
// E. fail(): per-type base and cap, Retry-After as a floor (capped at an
//    hour), and never more attempts than the budget.
// F. End to end through a worker: a 429 with Retry-After: 8 is retried
//    after exactly 8s, and a payload-supplied URL to a host outside the
//    allowlist dead-letters without a request.
//
// Run with NO other workers running and an empty queue (part F).
//
// Usage:
//   npx ts-node src/test/hardening.ts

const checker = createChecker();
const { check } = checker;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

interface Hit {
  method: string;
  path: string;
  headers: http.IncomingHttpHeaders;
  body: string;
}

function startMock() {
  const hits: Hit[] = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      const url = new URL(req.url ?? "/", "http://mock");
      hits.push({ method: req.method ?? "", path: url.pathname, headers: req.headers, body });
      const q = url.searchParams;
      if (url.pathname === "/redirect") {
        res.writeHead(Number(q.get("code") ?? 302), { location: q.get("to") ?? "/echo" });
        return res.end();
      }
      if (url.pathname === "/loop") {
        res.writeHead(302, { location: "/loop" });
        return res.end();
      }
      if (url.pathname === "/ra") {
        const headers: Record<string, string> = { "content-type": "application/json" };
        if (q.get("ra") !== null) headers["retry-after"] = q.get("ra")!;
        res.writeHead(Number(q.get("code") ?? 429), headers);
        return res.end(JSON.stringify({ error: "slow down" }));
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ method: req.method, path: url.pathname, body }));
    });
  });
  return new Promise<{ origin: string; port: number; hits: Hit[]; close: () => Promise<void> }>((resolve) =>
    server.listen(0, "127.0.0.1", () => {
      const port = (server.address() as AddressInfo).port;
      resolve({
        origin: `http://127.0.0.1:${port}`,
        port,
        hits,
        close: () => {
          server.closeAllConnections();
          return new Promise((r) => server.close(() => r()));
        },
      });
    })
  );
}

const policy = (hosts: string[] | null): NetPolicy => ({ allowedHosts: hosts });
const refused = (url: string, p: NetPolicy) => {
  try {
    checkUrl(new URL(url), p);
    return false;
  } catch (err) {
    return err instanceof BlockedDestinationError;
  }
};

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  const T = `hd${Date.now().toString(36)}`;

  // ------------------------------------------------------------------ A
  console.log("part A: address classification");
  const privateOnes = [
    "127.0.0.1", "127.255.255.254", "10.1.2.3", "172.16.0.1", "172.31.255.255", "192.168.1.7",
    "169.254.169.254", "100.64.0.1", "0.0.0.0", "224.0.0.1", "255.255.255.255", "198.18.0.1",
    "::1", "::", "fc00::1", "fd12:3456::1", "fe80::1", "fe80::1%eth0", "ff02::1",
    "::ffff:127.0.0.1", "::ffff:7f00:1", "::ffff:a9fe:a9fe", "64:ff9b::7f00:1", "::127.0.0.1", "[::1]",
    "not-an-ip",
  ];
  const publicOnes = ["8.8.8.8", "1.1.1.1", "93.184.216.34", "172.32.0.1", "100.128.0.1", "2606:4700:4700::1111", "::ffff:8.8.8.8", "64:ff9b::808:808"];
  const wronglyPublic = privateOnes.filter((a) => !isPrivateAddress(a));
  const wronglyPrivate = publicOnes.filter((a) => isPrivateAddress(a));
  check(`${privateOnes.length} internal addresses refused (incl. metadata, IPv4-mapped, NAT64)`, wronglyPublic.length === 0, wronglyPublic);
  check(`${publicOnes.length} public addresses allowed (incl. edge-of-range 172.32/100.128)`, wronglyPrivate.length === 0, wronglyPrivate);

  // ------------------------------------------------------------------ B
  console.log("part B: URL rules");
  const open = policy(null);
  const loopbackSpellings = [
    "http://127.0.0.1/", "http://2130706433/", "http://0x7f.1/", "http://0177.0.0.1/", "http://[::ffff:127.0.0.1]/",
    "http://[::ffff:7f00:1]/", "http://0/", "http://localhost/", "http://LocalHost./", "http://app.localhost/",
    "http://169.254.169.254/latest/meta-data/",
  ];
  const slipped = loopbackSpellings.filter((u) => !refused(u, open));
  check(`${loopbackSpellings.length} spellings of loopback/metadata refused with no allowlist`, slipped.length === 0, slipped);
  check("a public host passes with no allowlist", !refused("https://api.example.com/x", open));
  check("non-http schemes are refused", refused("file:///etc/passwd", open) && refused("ftp://example.com/", open));
  const list = policy(["api.example.com", "*.hooks.example.com", "127.0.0.1"]);
  check("allowlist: exact entry passes, others don't", !refused("https://api.example.com/", list) && refused("https://example.com/", list) && refused("https://evil.com/", list));
  check(
    "allowlist: *.hooks.example.com matches subdomains, not the apex or look-alikes",
    !refused("https://a.hooks.example.com/", list) && refused("https://hooks.example.com/", list) && refused("https://evilhooks.example.com/", list)
  );
  check("an exact entry unlocks that private address (and only that one)", !refused("http://127.0.0.1:9/", list) && refused("http://127.0.0.2/", list) && refused("http://[::1]/", list));
  check("a wildcard never unlocks a private address", refused("http://a.localhost/", policy(["*.localhost"])));

  // Resolver level, with a scripted DNS answer: a name may not resolve to
  // ANY private address, and the socket gets exactly the checked answer.
  const lookupWith = (answer: { address: string; family: number }[], all: boolean) =>
    new Promise<{ err: Error | null; result: unknown }>((resolve) =>
      guardedLookup(open, (_h, _o, cb) => cb(null, answer))("rebind.example", { all }, (err, address, family) =>
        resolve({ err, result: all ? address : { address, family } })
      )
    );
  const mixed = await lookupWith([{ address: "93.184.216.34", family: 4 }, { address: "10.0.0.5", family: 4 }], true);
  const clean = await lookupWith([{ address: "93.184.216.34", family: 4 }], false);
  check("resolver: one private answer among public ones refuses the name", mixed.err instanceof BlockedDestinationError, mixed.err?.message);
  check("resolver: a public answer is handed to the socket unchanged", clean.err === null && JSON.stringify(clean.result) === '{"address":"93.184.216.34","family":4}', clean);

  // ------------------------------------------------------------------ C
  console.log("part C: save-time checks");
  const saveProblem = (url: string, p: NetPolicy = open) => {
    try {
      validateConfig("http", { url, method: "GET" }, p);
      return null;
    } catch (err) {
      return err instanceof ConfigError ? err.message : String(err);
    }
  };
  check("saving a type aimed at the metadata service is refused", /url refused/.test(saveProblem("http://169.254.169.254/latest/meta-data") ?? ""));
  check("...also when only the path is templated", /url refused/.test(saveProblem("http://10.0.0.5:8080/{{payload.path}}") ?? ""));
  check("...and a host outside the allowlist", /not in HTTP_ALLOWED_HOSTS/.test(saveProblem("https://evil.com/", list) ?? ""));
  check("a templated host is accepted at save time (checked when it runs)", saveProblem("{{payload.target}}") === null && saveProblem("https://{{payload.host}}/x") === null);

  // ------------------------------------------------------------------ D
  console.log("part D: run-time checks (in-process)");
  const A = await startMock();
  const B = await startMock();
  const fakeJob = (payload: unknown = {}): Job => ({ id: randomUUID(), jobType: `${T}.inproc`, payload, attempts: 1 }) as Job;
  const ctxFor = (job: Job): HandlerContext => ({
    jobId: job.id,
    attempt: 1,
    maxAttempts: 1,
    signal: new AbortController().signal,
    once: async () => {
      throw new Error("not used");
    },
    effectKey: (n) => `${job.id}:${n}`,
  });
  const def = (config: Record<string, unknown>): JobTypeDef => ({
    name: `${T}.inproc`,
    kind: "http",
    config,
    description: "",
    defaultPriority: 0,
    defaultMaxAttempts: 1,
    timeoutMs: 10_000,
    paused: false,
    retryBaseMs: null,
    retryMaxMs: null,
    createdAt: new Date(),
    updatedAt: new Date(),
  });
  const deps = { jobTypeExists: async () => true };
  const run = async (hosts: string | undefined, config: Record<string, unknown>, payload: unknown = {}) => {
    if (hosts === undefined) delete process.env.HTTP_ALLOWED_HOSTS;
    else process.env.HTTP_ALLOWED_HOSTS = hosts;
    const job = fakeJob(payload);
    try {
      return { ok: true as const, result: (await runJobType(def(config), job, ctxFor(job), deps)) as any };
    } catch (err) {
      return { ok: false as const, err: err as Error };
    }
  };
  const hitsTo = (m: { hits: Hit[] }, path: string) => m.hits.filter((h) => h.path === path).length;
  process.env.TQ_SECRET_HD_TOKEN = "hd-secret-value";

  try {
    // Refused before any I/O: the worker re-validates the config (same
    // check as save time) before running it.
    const local = await run(undefined, { url: `http://localhost:${A.port}/echo`, method: "GET" });
    check(
      "no allowlist: http://localhost is refused (terminal, before any request)",
      !local.ok && local.err instanceof TerminalError && /'localhost' is a private or internal address/.test(local.err.message) && hitsTo(A, "/echo") === 0,
      local.ok ? local.result : local.err.message
    );

    const machine = os.hostname();
    const viaHostname = await run(undefined, { url: `http://${machine}:${A.port}/echo`, method: "GET" });
    check(
      `a name that resolves to private addresses (this machine, '${machine}') is refused at connect time`,
      !viaHostname.ok && viaHostname.err instanceof BlockedDestinationError && /resolves to private/.test(viaHostname.err.message),
      viaHostname.ok ? viaHostname.result : viaHostname.err.message
    );

    const before = hitsTo(A, "/nip");
    const nip = await run(undefined, { url: `http://127.0.0.1.nip.io:${A.port}/nip`, method: "GET" });
    if (!nip.ok && /ENOTFOUND|EAI_AGAIN/.test(nip.err.message)) {
      console.log("  skip public DNS name resolving to 127.0.0.1 (no internet DNS)");
    } else {
      check(
        "a PUBLIC name whose DNS answer is 127.0.0.1 (127.0.0.1.nip.io) is refused, and the server sees nothing",
        !nip.ok && nip.err instanceof BlockedDestinationError && hitsTo(A, "/nip") === before,
        nip.ok ? nip.result : nip.err.message
      );
      const wild = await run("*.nip.io", { url: `http://127.0.0.1.nip.io:${A.port}/nip`, method: "GET" });
      check("...a wildcard entry (*.nip.io) doesn't unlock it", !wild.ok && wild.err instanceof BlockedDestinationError);
      const exact = await run("127.0.0.1.nip.io", { url: `http://127.0.0.1.nip.io:${A.port}/nip`, method: "GET" });
      check("...an exact entry does (deliberate opt-in works through DNS too)", exact.ok && hitsTo(A, "/nip") === before + 1, exact.ok ? exact.result.status : exact.err.message);
    }

    const allowed = await run("127.0.0.1", { url: `${A.origin}/echo`, method: "GET" });
    check("allowlisted 127.0.0.1 works", allowed.ok && allowed.result.status === 200, allowed.ok ? allowed.result.status : allowed.err.message);

    const sameOrigin = await run("127.0.0.1", { url: `${A.origin}/redirect?to=/echo`, method: "GET" });
    check("a same-origin redirect is followed", sameOrigin.ok && sameOrigin.result.body?.path === "/echo", sameOrigin.ok ? sameOrigin.result : sameOrigin.err.message);

    const toMeta = await run("127.0.0.1", { url: `${A.origin}/redirect?to=${encodeURIComponent("http://169.254.169.254/latest/meta-data/")}`, method: "GET" });
    check(
      "a redirect to the metadata service is refused at the hop",
      !toMeta.ok && toMeta.err instanceof BlockedDestinationError && /redirected to 169\.254\.169\.254/.test(toMeta.err.message),
      toMeta.ok ? toMeta.result : toMeta.err.message
    );
    const bHits = hitsTo(B, "/echo");
    const toUnlisted = await run("127.0.0.1", { url: `${A.origin}/redirect?to=${encodeURIComponent(`http://localhost:${B.port}/echo`)}`, method: "GET" });
    check(
      "a redirect to a host outside the allowlist is refused, and that host sees nothing",
      !toUnlisted.ok && toUnlisted.err instanceof BlockedDestinationError && hitsTo(B, "/echo") === bHits,
      toUnlisted.ok ? toUnlisted.result : toUnlisted.err.message
    );

    const crossCfg = {
      url: `${A.origin}/redirect?code=307&to=${encodeURIComponent(`${B.origin}/landing`)}`,
      method: "POST",
      headers: { Authorization: "Bearer {{secret.HD_TOKEN}}", "X-Custom": "1", Accept: "application/json" },
      body: { hello: "world" },
    };
    const cross = await run("127.0.0.1", crossCfg);
    const first = A.hits.filter((h) => h.path === "/redirect").at(-1);
    const landed = B.hits.filter((h) => h.path === "/landing").at(-1);
    check(
      "cross-origin 307: the secret Authorization reached the first host only",
      cross.ok && first?.headers.authorization === "Bearer hd-secret-value" && landed !== undefined && landed.headers.authorization === undefined,
      { first: first?.headers.authorization, landed: landed?.headers.authorization }
    );
    check(
      "...custom headers dropped, Accept + Idempotency-Key kept, 307 kept POST and its body",
      landed?.headers["x-custom"] === undefined &&
        landed?.headers.accept === "application/json" &&
        /:http$/.test(String(landed?.headers["idempotency-key"])) &&
        landed?.method === "POST" &&
        landed?.body === '{"hello":"world"}',
      landed && { method: landed.method, body: landed.body, headers: landed.headers }
    );

    const see = await run("127.0.0.1", { url: `${A.origin}/redirect?code=303&to=/after303`, method: "POST", body: { x: 1 } });
    const after = A.hits.filter((h) => h.path === "/after303").at(-1);
    check("303 after POST continues as GET without a body", see.ok && after?.method === "GET" && after.body === "", after && { method: after.method, body: after.body });

    const loop = await run("127.0.0.1", { url: `${A.origin}/loop`, method: "GET" });
    check(
      "a redirect loop stops after 5 hops (terminal)",
      !loop.ok && loop.err instanceof TerminalError && /more than 5 redirects/.test(loop.err.message) && hitsTo(A, "/loop") === 6,
      { err: loop.ok ? null : loop.err.message, hops: hitsTo(A, "/loop") }
    );
    const noFollow = await run("127.0.0.1", { url: `${A.origin}/redirect?to=/echo`, method: "GET", followRedirects: false });
    check("followRedirects: false treats the 302 as the answer (terminal, not followed)", !noFollow.ok && noFollow.err instanceof TerminalError && / returned 302/.test(noFollow.err.message));

    const raSecs = await run("127.0.0.1", { url: `${A.origin}/ra?code=429&ra=7`, method: "GET" });
    check(
      "429 + Retry-After: 7 -> RetryAfterError(7000ms)",
      !raSecs.ok && raSecs.err instanceof RetryAfterError && raSecs.err.retryAfterMs === 7000,
      raSecs.ok ? raSecs.result : { name: raSecs.err.name, ms: (raSecs.err as RetryAfterError).retryAfterMs }
    );
    const date = new Date(Date.now() + 9_000).toUTCString();
    const raDate = await run("127.0.0.1", { url: `${A.origin}/ra?code=503&ra=${encodeURIComponent(date)}`, method: "GET" });
    const ms = !raDate.ok && raDate.err instanceof RetryAfterError ? raDate.err.retryAfterMs : -1;
    check("503 + Retry-After as an HTTP date -> about 8-9s", ms > 7_000 && ms <= 9_000, ms);
    const raJunk = await run("127.0.0.1", { url: `${A.origin}/ra?code=503&ra=soon`, method: "GET" });
    const raNone = await run("127.0.0.1", { url: `${A.origin}/ra?code=503`, method: "GET" });
    check(
      "an unparseable or missing Retry-After is an ordinary retryable error",
      !raJunk.ok && !raNone.ok && ![raJunk.err, raNone.err].some((e) => e instanceof RetryAfterError || e instanceof TerminalError)
    );
    const ra400 = await run("127.0.0.1", { url: `${A.origin}/ra?code=400&ra=5`, method: "GET" });
    check("Retry-After on a terminal status doesn't make it retryable", !ra400.ok && ra400.err instanceof TerminalError);

    // ---------------------------------------------------------------- E
    console.log("part E: retry policy in fail()");
    await store.upsertJobType({ name: `${T}.fast`, kind: "code", retryBaseMs: 100 });
    await store.upsertJobType({ name: `${T}.capped`, kind: "code", retryBaseMs: 1000, retryMaxMs: 1500 });
    const W = "hardening-test";
    // A job claimed by W, `attempts` runs in. Enqueued an hour out so no
    // worker could take it; claimed by hand, like the partitioning test.
    const claimedJob = async (jobType: string, attempts: number, maxAttempts = 5) => {
      const j = await store.enqueue({ jobType, payload: {}, maxAttempts, delayMs: 3_600_000 });
      await pool.query(
        `UPDATE jobs SET status = 'claimed', claimed_by = $2, claimed_at = now(),
                lease_expires_at = now() + interval '1 minute', attempts = $3 WHERE id = $1`,
        [j.id, W, attempts]
      );
      return j.id;
    };
    const failAndMeasure = async (id: string, retryable: boolean, retryAfterMs?: number) => {
      const outcome = await store.fail(id, W, "boom", retryable, { retryAfterMs });
      const { rows } = await pool.query(
        `SELECT status, extract(epoch FROM run_at - updated_at) * 1000 AS delay FROM jobs WHERE id = $1`,
        [id]
      );
      return { outcome, status: rows[0].status as string, dbDelay: Number(rows[0].delay) };
    };
    const within = (x: number, lo: number, hi: number) => x >= lo && x <= hi + 1;

    const dflt = await failAndMeasure(await claimedJob(`${T}.no-row`, 1), true);
    check("no type row: global default, first retry 4-4.8s", dflt.outcome.outcome === "retry" && within(dflt.dbDelay, 4000, 4800), dflt);
    const fast = await failAndMeasure(await claimedJob(`${T}.fast`, 1), true);
    check("retryBaseMs 100: first retry 200-240ms", within(fast.dbDelay, 200, 240), fast);
    const fast3 = await failAndMeasure(await claimedJob(`${T}.fast`, 3), true);
    check("retryBaseMs 100: third retry 800-960ms (doubles)", within(fast3.dbDelay, 800, 960), fast3);
    const capped = await failAndMeasure(await claimedJob(`${T}.capped`, 4), true);
    check("retryMaxMs 1500 caps the growth (base 1000 x 2^4 -> 1500-1800ms)", within(capped.dbDelay, 1500, 1800), capped);
    const raFloor = await failAndMeasure(await claimedJob(`${T}.fast`, 1), true, 7000);
    check(
      "Retry-After 7s beats a 200ms backoff: waits exactly 7000ms, and fail() reports it",
      Math.abs(raFloor.dbDelay - 7000) < 1 && raFloor.outcome.outcome === "retry" && Math.round(raFloor.outcome.delayMs) === 7000,
      raFloor
    );
    const raLow = await failAndMeasure(await claimedJob(`${T}.no-row`, 1), true, 1000);
    check("a Retry-After shorter than the backoff doesn't shorten it (4-4.8s)", within(raLow.dbDelay, 4000, 4800), raLow);
    const raHuge = await failAndMeasure(await claimedJob(`${T}.fast`, 1), true, 5 * 3600_000);
    check("Retry-After of 5 hours is capped at 1 hour", Math.abs(raHuge.dbDelay - RETRY_AFTER_CAP_MS) < 1, raHuge);
    const raLast = await failAndMeasure(await claimedJob(`${T}.fast`, 3, 3), true, 7000);
    check("on the last attempt, Retry-After doesn't buy another run (dead-lettered)", raLast.status === "dead_letter" && raLast.outcome.outcome === "dead_letter", raLast);

    // ---------------------------------------------------------------- F
    console.log("part F: through a worker");
    // Part E's jobs are pending (retrying, an hour out); they're ours, not
    // competition, but the empty-queue guard can't tell.
    await pool.query(`UPDATE jobs SET status = 'cancelled' WHERE job_type LIKE $1 AND status = 'pending'`, [`${T}.%`]);
    await requireEmptyQueue(pool);
    await store.upsertJobType({
      name: `${T}.ra`,
      kind: "http",
      config: validateConfig("http", { url: `${A.origin}/ra?code=429&ra=8`, method: "POST" }, policy(["127.0.0.1"])),
      defaultMaxAttempts: 3,
    });
    await store.upsertJobType({
      name: `${T}.target`,
      kind: "http",
      config: validateConfig("http", { url: "{{payload.target}}", method: "GET" }, policy(["127.0.0.1"])),
      defaultMaxAttempts: 3,
    });
    const worker = startProcess("worker", "src/worker.ts", {
      HTTP_ALLOWED_HOSTS: "127.0.0.1",
      POLL_INTERVAL_MS: "50",
      JOB_TYPE_CACHE_MS: "0",
    });
    try {
      const raJob = await store.enqueue({ jobType: `${T}.ra`, payload: {} });
      const retrying = await waitFor(store, raJob.id, (j) => j.status === "pending" && j.attempts === 1, 15_000);
      const { rows } = await pool.query(`SELECT extract(epoch FROM run_at - updated_at) * 1000 AS d FROM jobs WHERE id = $1`, [raJob.id]);
      check(
        "worker: 429 with Retry-After: 8 is rescheduled exactly 8000ms out (default backoff would be 4-4.8s)",
        retrying !== null && Math.abs(Number(rows[0].d) - 8000) < 1 && /Retry-After 8s/.test(retrying.lastError ?? ""),
        { delay: rows[0]?.d, lastError: retrying?.lastError }
      );
      await store.cancel(raJob.id);

      const sneaky = await store.enqueue({ jobType: `${T}.target`, payload: { target: `http://localhost:${B.port}/sneaky` } });
      const done = await waitFor(store, sneaky.id, (j) => j.status === "dead_letter" || j.status === "succeeded", 15_000);
      check(
        "worker: a payload-supplied URL outside the allowlist dead-letters on attempt 1, no request made",
        done?.status === "dead_letter" && done.attempts === 1 && /not in HTTP_ALLOWED_HOSTS/.test(done.lastError ?? "") && hitsTo(B, "/sneaky") === 0,
        { status: done?.status, attempts: done?.attempts, lastError: done?.lastError, hits: hitsTo(B, "/sneaky") }
      );
    } finally {
      await kill(worker);
    }
  } finally {
    await pool.query(`UPDATE jobs SET status = 'cancelled' WHERE job_type LIKE $1 AND status = 'pending'`, [`${T}.%`]);
    await pool.query(`DELETE FROM job_types WHERE name LIKE $1`, [`${T}.%`]);
    await A.close();
    await B.close();
    await pool.end();
  }

  await sleep(0);
  const failures = checker.failures;
  console.log(failures === 0 ? "\nPASS: Phase 10 hardening verified." : `\nFAIL: ${failures} check(s) failed.`);
  process.exitCode = failures === 0 ? 0 : 1;
}

main()
  .catch((err) => {
    console.error("hardening test crashed:", err);
    process.exitCode = 1;
  })
  .finally(killAll);
