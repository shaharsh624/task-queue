import { Pool } from "pg";
import { PostgresStore } from "../store/postgresStore";
import { createApp } from "./app";

// Process entry point for the HTTP API: the composition root that
// picks the concrete Store. app.ts never learns it's talking to
// Postgres.
//
// Usage:
//   npx ts-node src/api/server.ts
//
// Env: DATABASE_URL, API_PORT (3001), CORS_ORIGIN (http://localhost:5173,
// comma-separated for several; empty for none, when the API serves the
// dashboard itself), DASHBOARD_DIR (a built frontend/dist to serve at /).
//
// Every route except /api/health needs an API key: create the first
// admin key with `npx ts-node src/keys.ts create --name=me --role=admin`.

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";
const PORT = process.env.API_PORT ? parseInt(process.env.API_PORT, 10) : 3001;
const CORS_ORIGIN = (process.env.CORS_ORIGIN ?? "http://localhost:5173")
  .split(",")
  .map((s) => s.trim())
  .filter((s) => s !== "");
const DASHBOARD_DIR = process.env.DASHBOARD_DIR || undefined;

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  // Fail fast at startup if the DB is unreachable, rather than
  // listening happily and 500-ing every request.
  await pool.query("SELECT 1");

  const store = new PostgresStore(pool);
  const app = createApp(store, { corsOrigin: CORS_ORIGIN, dashboardDir: DASHBOARD_DIR });
  const server = app.listen(PORT, () => {
    console.log(
      `API listening on http://localhost:${PORT} (CORS origin: ${CORS_ORIGIN.join(", ") || "none"}` +
        `${DASHBOARD_DIR ? `, dashboard from ${DASHBOARD_DIR}` : ""})`
    );
  });
  // A fresh install has no keys, so nothing can call the API yet: say how.
  store
    .listApiKeys()
    .then((keys) => {
      if (!keys.some((k) => k.role === "admin" && !k.revokedAt)) {
        console.log("note: no admin API key exists. Create one: npx ts-node src/keys.ts create --name=me --role=admin");
      }
    })
    .catch((err) => console.error("could not list API keys:", err.message));

  // Stop accepting connections, let in-flight requests finish, then
  // close the pool. Ctrl+C in PowerShell delivers SIGINT.
  const shutdown = () => {
    console.log("shutting down API...");
    server.close(() => {
      pool.end().finally(() => process.exit(0));
    });
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

main().catch((err) => {
  console.error("API failed to start:", err);
  process.exit(1);
});
