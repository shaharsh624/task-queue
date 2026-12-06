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
// comma-separated for several).

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";
const PORT = process.env.API_PORT ? parseInt(process.env.API_PORT, 10) : 3001;
const CORS_ORIGIN = (process.env.CORS_ORIGIN ?? "http://localhost:5173")
  .split(",")
  .map((s) => s.trim());

async function main() {
  const pool = new Pool({ connectionString: DB_URL });
  // Fail fast at startup if the DB is unreachable, rather than
  // listening happily and 500-ing every request.
  await pool.query("SELECT 1");

  const app = createApp(new PostgresStore(pool), { corsOrigin: CORS_ORIGIN });
  const server = app.listen(PORT, () => {
    console.log(`API listening on http://localhost:${PORT} (CORS origin: ${CORS_ORIGIN.join(", ")})`);
  });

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
