import fs from "fs";
import path from "path";
import { Pool } from "pg";
import { TerminalError } from "../handlers/errors";
import { ExecRun } from "./context";
import { render } from "./template";
import { SqlConfig } from "./validate";

// kind 'sql': runs one saved query from the queries folder.
//
// Same safety model as scripts: a job type NAMES a .sql file that already
// sits in QUERIES_DIR (default <repo>/queries) and supplies its
// parameters. Payload values only ever travel as bound parameters ($1,
// $2...), never as SQL text, so a payload can't inject SQL.
//
// Connections:
//   "queue" (default): this queue's own database, through the effects
//       ledger: the query and the ledger row commit in ONE transaction,
//       so the query's writes happen exactly once per job, no matter how
//       many times the job is delivered. Re-deliveries return the first
//       run's result without re-running the query.
//   any other name, e.g. "reporting": the database in the worker's env
//       TQ_SQL_REPORTING. Plain transaction, so at-least-once: the query
//       must be idempotent (or read-only: set readOnly to have Postgres
//       refuse writes).
//
// statement_timeout is set to the type's timeout, so a runaway query is
// cancelled by the server, not just abandoned by the worker.
//
// This file is the one place besides postgresStore.ts that imports pg:
// it talks to OTHER databases. The queue's own tables are still reached
// only through the Store (ctx.once).
//
// Outcome policy: connection loss, serialization failures, deadlocks,
// lock timeouts and cancellations are retryable. Everything else
// (syntax, constraint violation, bad data, write in a read-only
// transaction) is terminal: the same query will fail the same way.

export interface SqlResult {
  command: string;
  rowCount: number;
  rows: unknown[];
  truncated: boolean; // more rows than maxRows came back
  connection: string;
  replayed: boolean;
}

const ROOT = path.resolve(__dirname, "../..");
const pools = new Map<string, Pool>();

export function queriesDir(): string {
  return path.resolve(process.env.QUERIES_DIR ?? path.join(ROOT, "queries"));
}

export async function runSql(run: ExecRun, config: Record<string, unknown>, timeoutMs: number): Promise<SqlResult> {
  const c = render(config, run.scope) as unknown as SqlConfig;
  const sql = loadQuery(c.query);
  const params = (c.params ?? []).map(toParam);
  const maxRows = c.maxRows ?? 100;
  const connection = c.connection ?? "queue";

  const shape = (r: { rows: unknown[]; rowCount: number; command?: string }) => ({
    command: r.command ?? "",
    rowCount: r.rowCount,
    rows: r.rows.slice(0, maxRows),
    truncated: r.rows.length > maxRows,
    connection,
  });

  try {
    if (connection === "queue") {
      const { result, replayed } = await run.ctx.once("sql", async (tx) => {
        await tx.query(`SELECT set_config('statement_timeout', $1, true)`, [String(timeoutMs)]);
        const r = await tx.query(sql, params);
        return shape({ ...r, command: firstWord(sql) });
      });
      return { ...result, replayed };
    }

    const pool = poolFor(connection);
    const client = await pool.connect();
    try {
      await client.query(c.readOnly ? "BEGIN READ ONLY" : "BEGIN");
      await client.query(`SELECT set_config('statement_timeout', $1, true)`, [String(timeoutMs)]);
      const r = await client.query(sql, params);
      await client.query("COMMIT");
      return { ...shape({ rows: r.rows, rowCount: r.rowCount ?? 0, command: r.command }), replayed: false };
    } catch (err) {
      await client.query("ROLLBACK").catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  } catch (err) {
    throw classify(err);
  }
}

function loadQuery(name: string): string {
  const dir = queriesDir();
  const file = path.resolve(dir, name);
  // validateConfig already refused paths; check the resolved file anyway.
  if (path.dirname(file) !== dir) throw new TerminalError(`sql: '${name}' is not inside the queries folder`);
  try {
    return fs.readFileSync(file, "utf8");
  } catch {
    throw new TerminalError(`sql: query '${name}' not found in the queries folder`);
  }
}

function poolFor(connection: string): Pool {
  const envName = `TQ_SQL_${connection.toUpperCase()}`;
  const url = process.env[envName];
  if (!url) throw new TerminalError(`sql: connection '${connection}' is not configured on this worker (env ${envName})`);
  let pool = pools.get(url);
  if (!pool) {
    pool = new Pool({ connectionString: url, max: 2 });
    pool.on("error", () => {}); // idle-client errors surface on the next query instead
    pools.set(url, pool);
  }
  return pool;
}

// pg sends objects/arrays as JSON text, which is what a jsonb parameter
// wants; a plain JS array would be sent as a Postgres array instead.
function toParam(v: unknown): unknown {
  if (v !== null && typeof v === "object" && !(v instanceof Date)) return JSON.stringify(v);
  return v;
}

function firstWord(sql: string): string {
  const stripped = sql.replace(/--.*$/gm, "").trim();
  return (stripped.split(/\s+/)[0] ?? "").toUpperCase();
}

const RETRYABLE_SQLSTATE = [/^08/, /^40/, /^53/, /^57/, /^55P03$/];

function classify(err: unknown): Error {
  if (err instanceof TerminalError) return err;
  const e = err as { code?: string; message?: string };
  const msg = `sql: ${e.message ?? String(err)}${e.code ? ` (SQLSTATE ${e.code})` : ""}`;
  // No SQLSTATE: a Node-level error (ECONNREFUSED, connection reset): retryable.
  if (!e.code || !/^[0-9A-Z]{5}$/.test(e.code) || RETRYABLE_SQLSTATE.some((re) => re.test(e.code!))) {
    return new Error(msg);
  }
  return new TerminalError(msg);
}
