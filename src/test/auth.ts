import { AddressInfo } from "net";
import path from "path";
import { Pool } from "pg";
import { createApp } from "../api/app";
import { generateApiKey } from "../api/auth";
import { ApiRole } from "../job/types";
import { PostgresStore } from "../store/postgresStore";
import { createChecker, DB_URL } from "./harness";

// Phase 10 proof: authentication and per-route authorization.
//
// Runs the real Express app in-process on an ephemeral port (no API
// server needed), against the real database.
//
// A. The route table. SPEC below is the intended access level of every
//    route. The app's actual routes (read from Express's router) must be
//    exactly SPEC's: a route added without a decision here fails, so
//    nobody can add an endpoint and forget to think about who may call
//    it.
// B. The matrix: every route x {no key, malformed, unknown, revoked,
//    viewer, operator, admin}. Anonymous/bad keys get 401; a role below
//    the route's gets 403; a sufficient role gets past auth (whatever
//    the route itself then says: 200, 400, 404). Requests are shaped to
//    change nothing (unknown names, invalid bodies).
// C. Key handling: only the hash is stored, the plaintext appears once
//    (creation response) and never in a listing; revocation is immediate;
//    you can't revoke your own key; the header is the only way in (no
//    query parameter, no Basic auth); last_used_at is recorded.
// D. Serving the dashboard: its files are public, the API behind it is
//    not; security headers; CORS only for the configured origin.
//
// Usage:
//   npx ts-node src/test/auth.ts

type Access = ApiRole | "public";

const SPEC: Record<string, Access> = {
  "GET /api/health": "public",
  "GET /api/whoami": "viewer",
  "GET /api/stats": "viewer",
  "GET /api/jobs": "viewer",
  "GET /api/jobs/:id": "viewer",
  "GET /api/jobs/:id/events": "viewer",
  "GET /api/jobs/:id/children": "viewer",
  "GET /api/metrics": "viewer",
  "GET /metrics": "viewer",
  "GET /api/schedules": "viewer",
  "GET /api/job-types": "viewer",
  "GET /api/job-types-catalog": "viewer",
  "GET /api/job-types/:name": "viewer",
  "POST /api/jobs": "operator",
  "POST /api/jobs/:id/cancel": "operator",
  "POST /api/jobs/:id/retry": "operator",
  "POST /api/dead-letter/replay": "operator",
  "PATCH /api/schedules/:name": "operator",
  "PATCH /api/job-types/:name": "operator",
  "PUT /api/schedules/:name": "admin",
  "DELETE /api/schedules/:name": "admin",
  "PUT /api/job-types/:name": "admin",
  "DELETE /api/job-types/:name": "admin",
  "GET /api/keys": "admin",
  "POST /api/keys": "admin",
  "POST /api/keys/:id/revoke": "admin",
};

const RANK: Record<Access, number> = { public: -1, viewer: 0, operator: 1, admin: 2 };

const checker = createChecker();
const { check } = checker;

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  const tag = `authz-${Date.now()}`;

  const keys: Record<string, string> = {};
  const keyIds: Record<string, string> = {};
  for (const role of ["viewer", "operator", "admin", "revoked"] as const) {
    const k = generateApiKey();
    const created = await store.createApiKey({
      name: `${tag}-${role}`,
      role: role === "revoked" ? "admin" : role,
      keyHash: k.keyHash,
      keyPrefix: k.keyPrefix,
    });
    keys[role] = k.key;
    keyIds[role] = created.id;
  }
  await store.revokeApiKey(keyIds.revoked); // an admin key, revoked: must be worth nothing

  const app = createApp(store, { corsOrigin: ["http://allowed.example"] });
  const server = app.listen(0, "127.0.0.1");
  await new Promise((r) => server.once("listening", r));
  const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const call = (method: string, p: string, auth?: string, body?: unknown, headers: Record<string, string> = {}) =>
    fetch(`${base}${p}`, {
      method,
      headers: {
        ...(auth !== undefined ? { authorization: auth } : {}),
        ...(body !== undefined ? { "content-type": "application/json" } : {}),
        ...headers,
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });

  try {
    // ------------------------------------------------------------ A
    console.log("part A: every route has a declared access level");
    const stack = (app as unknown as { _router: { stack: { route?: { path: unknown; methods: Record<string, boolean> } }[] } })
      ._router.stack;
    const actual = new Set<string>();
    for (const layer of stack) {
      if (!layer.route) continue;
      for (const m of Object.keys(layer.route.methods)) actual.add(`${m.toUpperCase()} ${String(layer.route.path)}`);
    }
    const unlisted = [...actual].filter((r) => !(r in SPEC));
    const missing = Object.keys(SPEC).filter((r) => !actual.has(r));
    check(`the app's ${actual.size} routes are exactly the ${Object.keys(SPEC).length} in SPEC`, unlisted.length === 0 && missing.length === 0, {
      unlisted,
      missing,
    });

    // ------------------------------------------------------------ B
    console.log("part B: route x caller matrix");
    const fakeId = "00000000-0000-4000-8000-000000000000";
    const fakeName = `${tag}-nonexistent`;
    // Bodies that can't change anything: invalid, or aimed at nothing.
    const bodyFor = (route: string): unknown =>
      route === "POST /api/dead-letter/replay" ? { jobType: fakeName, limit: 1 } : route.startsWith("GET") ? undefined : {};
    const callers: { who: string; auth: string | undefined; rank: number }[] = [
      { who: "no key", auth: undefined, rank: -1 },
      { who: "malformed key", auth: "Bearer tq_short", rank: -1 },
      { who: "unknown key", auth: `Bearer ${generateApiKey().key}`, rank: -1 },
      { who: "revoked admin key", auth: `Bearer ${keys.revoked}`, rank: -1 },
      { who: "viewer", auth: `Bearer ${keys.viewer}`, rank: 0 },
      { who: "operator", auth: `Bearer ${keys.operator}`, rank: 1 },
      { who: "admin", auth: `Bearer ${keys.admin}`, rank: 2 },
    ];
    const wrong: unknown[] = [];
    let cells = 0;
    for (const [route, access] of Object.entries(SPEC)) {
      const [method, pattern] = route.split(" ");
      const url = pattern.replace(":id", fakeId).replace(":name", fakeName);
      for (const c of callers) {
        const res = await call(method, url, c.auth, bodyFor(route));
        await res.arrayBuffer();
        cells++;
        const need = RANK[access];
        const expected = need < 0 ? "pass" : c.rank < 0 ? 401 : c.rank < need ? 403 : "pass";
        const ok = expected === "pass" ? res.status !== 401 && res.status !== 403 : res.status === expected;
        if (!ok) wrong.push({ route, caller: c.who, got: res.status, expected });
      }
    }
    check(`all ${cells} route x caller cells answer as SPEC says (401 / 403 / past auth)`, wrong.length === 0, wrong.slice(0, 10));

    const anon = await call("GET", "/api/jobs");
    check(
      "401 says how to authenticate (WWW-Authenticate: Bearer)",
      anon.status === 401 && /^Bearer/.test(anon.headers.get("www-authenticate") ?? ""),
      anon.headers.get("www-authenticate")
    );
    const forbidden = await call("PUT", `/api/job-types/${fakeName}`, `Bearer ${keys.operator}`, {});
    const fb = (await forbidden.json()) as { error?: string };
    check("403 names the role needed and the caller's", forbidden.status === 403 && /'admin'.*'operator'/.test(fb.error ?? ""), fb);

    // ------------------------------------------------------------ C
    console.log("part C: key handling");
    const who = await call("GET", "/api/whoami", `bearer ${keys.operator}`);
    const whoBody = (await who.json()) as { name?: string; role?: string };
    check(
      "whoami returns the key's name and role (scheme is case-insensitive)",
      who.status === 200 && whoBody.role === "operator" && whoBody.name === `${tag}-operator`,
      whoBody
    );
    const viaQuery = await call("GET", `/api/whoami?key=${keys.admin}&api_key=${keys.admin}`);
    check("a key in the query string is not accepted", viaQuery.status === 401, viaQuery.status);
    const viaBasic = await call("GET", "/api/whoami", `Basic ${Buffer.from(`x:${keys.admin}`).toString("base64")}`);
    check("a key via Basic auth is not accepted", viaBasic.status === 401, viaBasic.status);

    const createdRes = await call("POST", "/api/keys", `Bearer ${keys.admin}`, { name: `${tag}-made-by-api`, role: "viewer" });
    const created = (await createdRes.json()) as { id: string; key: string; role: string };
    check("admin creates a key; the response carries the plaintext once", createdRes.status === 201 && /^tq_/.test(created.key ?? ""), {
      status: createdRes.status,
      role: created.role,
    });
    const listing = await (await call("GET", "/api/keys", `Bearer ${keys.admin}`)).text();
    const everyKey = [...Object.values(keys), created.key];
    check(
      "the key listing contains no key (and no hash)",
      everyKey.every((k) => !listing.includes(k)) && !listing.includes("key_hash") && !/"[0-9a-f]{64}"/.test(listing)
    );
    const { rows: stored } = await pool.query(`SELECT * FROM api_keys WHERE name LIKE $1`, [`${tag}%`]);
    const dump = JSON.stringify(stored);
    check(
      `the database holds only hashes (${stored.length} test keys, no plaintext in any column)`,
      stored.length === 5 && everyKey.every((k) => !dump.includes(k)),
      stored.length
    );
    const newKeyWorks = await call("GET", "/api/whoami", `Bearer ${created.key}`);
    check("the new key works right away", newKeyWorks.status === 200, newKeyWorks.status);
    const revokeRes = await call("POST", `/api/keys/${created.id}/revoke`, `Bearer ${keys.admin}`);
    const afterRevoke = await call("GET", "/api/whoami", `Bearer ${created.key}`);
    check("revoking via the API locks the key out on the very next request", revokeRes.status === 200 && afterRevoke.status === 401, {
      revoke: revokeRes.status,
      after: afterRevoke.status,
    });
    const self = await call("POST", `/api/keys/${keyIds.admin}/revoke`, `Bearer ${keys.admin}`);
    check("an admin can't revoke the key they're using (409)", self.status === 409, self.status);
    const badRole = await call("POST", "/api/keys", `Bearer ${keys.admin}`, { name: "x", role: "root" });
    check("unknown role is refused (400)", badRole.status === 400, badRole.status);

    const { rows: used } = await pool.query(`SELECT name, last_used_at FROM api_keys WHERE id = ANY($1)`, [
      [keyIds.viewer, keyIds.revoked],
    ]);
    const byName = Object.fromEntries(used.map((r) => [r.name, r.last_used_at]));
    check(
      "last_used_at is recorded for a used key, never for a revoked one",
      byName[`${tag}-viewer`] !== null && byName[`${tag}-revoked`] === null,
      byName
    );

    // ------------------------------------------------------------ D
    console.log("part D: dashboard, headers, CORS");
    const dist = path.resolve(__dirname, "../../frontend/dist");
    const withUi = createApp(store, { corsOrigin: [], dashboardDir: dist });
    const uiServer = withUi.listen(0, "127.0.0.1");
    await new Promise((r) => uiServer.once("listening", r));
    const ui = `http://127.0.0.1:${(uiServer.address() as AddressInfo).port}`;
    try {
      const page = await fetch(`${ui}/`);
      const html = await page.text();
      const deep = await fetch(`${ui}/jobs/some-deep-link`);
      const apiBehind = await fetch(`${ui}/api/jobs`);
      const metricsBehind = await fetch(`${ui}/metrics`);
      const unknownApi = await fetch(`${ui}/api/nope`);
      check("the dashboard is served without a key (index.html at / and for deep links)", page.status === 200 && /<div id="root">/.test(html) && deep.status === 200, {
        page: page.status,
        deep: deep.status,
      });
      check(
        "...but /api, /metrics and unknown /api paths behind it still need one",
        apiBehind.status === 401 && metricsBehind.status === 401 && unknownApi.status === 401,
        { api: apiBehind.status, metrics: metricsBehind.status, unknown: unknownApi.status }
      );
      check(
        "security headers on responses (nosniff, no referrer, no framing)",
        page.headers.get("x-content-type-options") === "nosniff" &&
          page.headers.get("x-frame-options") === "DENY" &&
          page.headers.get("referrer-policy") === "no-referrer" &&
          page.headers.get("x-powered-by") === null
      );
    } finally {
      uiServer.close();
    }

    const preflight = (origin: string) =>
      fetch(`${base}/api/jobs`, {
        method: "OPTIONS",
        headers: { origin, "access-control-request-method": "GET", "access-control-request-headers": "authorization" },
      });
    const good = await preflight("http://allowed.example");
    const evil = await preflight("http://evil.example");
    check(
      "CORS allows the configured origin and no other",
      good.headers.get("access-control-allow-origin") === "http://allowed.example" &&
        evil.headers.get("access-control-allow-origin") !== "http://evil.example",
      { good: good.headers.get("access-control-allow-origin"), evil: evil.headers.get("access-control-allow-origin") }
    );
  } finally {
    server.close();
    await pool.query(`DELETE FROM api_keys WHERE name LIKE $1`, [`${tag}%`]);
    await pool.end();
  }

  const failures = checker.failures;
  console.log(failures === 0 ? "\nPASS: Phase 10 authentication verified." : `\nFAIL: ${failures} check(s) failed.`);
  process.exitCode = failures === 0 ? 0 : 1;
}

main().catch((err) => {
  console.error("auth test crashed:", err);
  process.exitCode = 1;
});
