import fs from "fs";
import path from "path";
import { Pool } from "pg";

// Applies migrations/NNNN_*.sql in order, each exactly once (Phase 10).
//
// Bookkeeping lives in schema_migrations(version). Each file runs in its
// own transaction together with its bookkeeping row, so a failed file
// leaves no trace and the next run retries it. A session advisory lock
// makes concurrent runs (two containers starting at once) take turns:
// the second one finds nothing left to do.
//
// Databases set up before this tool (migrations piped through psql by
// hand) have the tables but no schema_migrations. Running against one
// refuses, rather than re-running 0001 on top of a live schema; mark
// what's already there first:
//   npx ts-node src/migrate.ts --baseline=0011
//
// Usage:
//   npx ts-node src/migrate.ts            apply everything pending
//   npx ts-node src/migrate.ts --status   list applied / pending
//
// Env: DATABASE_URL, MIGRATIONS_DIR (default <repo>/migrations).

const DB_URL = process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";
const DIR = path.resolve(process.env.MIGRATIONS_DIR ?? path.join(__dirname, "..", "migrations"));
const LOCK_ID = 0x7451_0001; // arbitrary, fixed

function migrationFiles(): { version: string; file: string }[] {
  return fs
    .readdirSync(DIR)
    .filter((f) => /^\d{4}_.+\.sql$/.test(f))
    .sort()
    .map((file) => ({ version: file.slice(0, 4), file }));
}

async function main() {
  const baseline = process.argv.find((a) => a.startsWith("--baseline="))?.split("=")[1];
  const statusOnly = process.argv.includes("--status");
  const files = migrationFiles();
  const pool = new Pool({ connectionString: DB_URL });
  const client = await pool.connect();
  try {
    await client.query("SELECT pg_advisory_lock($1)", [LOCK_ID]);

    const { rows: hasTable } = await client.query(`SELECT to_regclass('public.schema_migrations') IS NOT NULL AS ok`);
    if (!hasTable[0].ok) {
      const { rows: legacy } = await client.query(`SELECT to_regclass('public.jobs') IS NOT NULL AS ok`);
      if (legacy[0].ok && !baseline) {
        throw new Error(
          "this database already has tables but no schema_migrations (migrations were applied by hand).\n" +
            "Mark the ones already applied, e.g.: npx ts-node src/migrate.ts --baseline=0011"
        );
      }
      await client.query(`CREATE TABLE schema_migrations (
        version    TEXT PRIMARY KEY,
        file       TEXT NOT NULL,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
      )`);
    }

    if (baseline) {
      if (!/^\d{4}$/.test(baseline)) throw new Error("--baseline takes a 4-digit version, e.g. 0011");
      const marked = files.filter((f) => f.version <= baseline);
      for (const f of marked) {
        await client.query(`INSERT INTO schema_migrations (version, file) VALUES ($1, $2) ON CONFLICT DO NOTHING`, [
          f.version,
          f.file,
        ]);
      }
      console.log(`baseline: marked ${marked.length} migration(s) up to ${baseline} as applied (not run)`);
    }

    const { rows } = await client.query(`SELECT version FROM schema_migrations`);
    const applied = new Set(rows.map((r) => r.version as string));
    const pending = files.filter((f) => !applied.has(f.version));

    if (statusOnly) {
      for (const f of files) console.log(`${applied.has(f.version) ? "applied" : "PENDING"}  ${f.file}`);
      return;
    }
    if (pending.length === 0) {
      console.log(`schema is up to date (${applied.size} migrations applied)`);
      return;
    }
    for (const f of pending) {
      const sql = fs.readFileSync(path.join(DIR, f.file), "utf8");
      await client.query("BEGIN");
      try {
        await client.query(sql);
        await client.query(`INSERT INTO schema_migrations (version, file) VALUES ($1, $2)`, [f.version, f.file]);
        await client.query("COMMIT");
        console.log(`applied ${f.file}`);
      } catch (err) {
        await client.query("ROLLBACK");
        throw new Error(`${f.file} failed, nothing from it was applied: ${(err as Error).message}`);
      }
    }
  } finally {
    await client.query("SELECT pg_advisory_unlock($1)", [LOCK_ID]).catch(() => {});
    client.release();
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err.message ?? err);
  process.exitCode = 1;
});
