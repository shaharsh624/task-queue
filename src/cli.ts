import { Pool } from "pg";
import { PostgresStore } from "./store/postgresStore";

// Minimal one-shot CLI: enqueue a single job, then exit. Placeholder
// for what becomes a real HTTP producer API later.
//
// Usage:
//   npx ts-node src/cli.ts --type=email.send --payload='{"to":"a@b.com"}' [--priority=2] [--partition-key=account:42]

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

function parseArgs(): { type: string; payload: string; priority: number | undefined; partitionKey: string | null } {
  const args = process.argv.slice(2);
  const get = (flag: string, fallback: string) => {
    const prefix = `--${flag}=`;
    const found = args.find((a) => a.startsWith(prefix));
    return found ? found.slice(prefix.length) : fallback;
  };

  return {
    type: get("type", "example.job"),
    payload: get("payload", "{}"),
    // Omitted = the job type's default priority (Phase 9).
    priority: get("priority", "") === "" ? undefined : parseInt(get("priority", ""), 10),
    partitionKey: get("partition-key", "") || null,
  };
}

async function main() {
  const { type, payload, priority, partitionKey } = parseArgs();

  let parsedPayload: unknown;
  try {
    parsedPayload = JSON.parse(payload);
  } catch {
    console.error(`payload is not valid JSON: ${payload}`);
    process.exit(1);
  }

  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);

  const job = await store.enqueue({
    jobType: type,
    payload: parsedPayload,
    priority,
    partitionKey,
  });

  console.log(
    `enqueued job ${job.id} (type=${job.jobType}, status=${job.status}` +
      (job.partitionKey ? `, partition=${job.partitionKey} #${job.partitionSeq}` : "") +
      ")"
  );
  await pool.end();
}

main().catch((err) => {
  console.error("enqueue failed:", err);
  process.exit(1);
});
