import { Pool } from "pg";
import { PostgresStore } from "../store/postgresStore";

// Enqueues a batch of jobs so there's real contention for multiple
// concurrent workers to fight over.
//
// Usage:
//   npx ts-node src/test/seed.ts 50

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

async function main() {
  const count = parseInt(process.argv[2] ?? "50", 10);

  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);

  console.log(`seeding ${count} jobs...`);

  for (let i = 0; i < count; i++) {
    await store.enqueue({
      jobType: "stress.test",
      payload: { index: i },
      priority: 0,
    });
  }

  console.log(`seeded ${count} jobs`);
  await pool.end();
}

main().catch((err) => {
  console.error("seed failed:", err);
  process.exit(1);
});
