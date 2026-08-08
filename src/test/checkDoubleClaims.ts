import { Pool } from "pg";

// The actual verdict of the stress test. Queries processed_by_log for
// any job_id that appears more than once — that would mean two workers
// both completed the same job, i.e. SKIP LOCKED failed to do its job.
//
// Usage:
//   npx ts-node src/test/checkDoubleClaims.ts

const DB_URL =
  process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

async function main() {
  const pool = new Pool({ connectionString: DB_URL });

  const { rows: totalRows } = await pool.query(`SELECT count(*) FROM processed_by_log`);
  const totalProcessed = parseInt(totalRows[0].count, 10);

  // GROUP BY job_id HAVING count(*) > 1 is the actual check: "find any
  // job_id that shows up more than once in the log."
  const { rows: duplicates } = await pool.query(`
    SELECT job_id, count(*) as times_completed, array_agg(worker_id) as workers
    FROM processed_by_log
    GROUP BY job_id
    HAVING count(*) > 1
  `);

  const { rows: succeededRows } = await pool.query(
    `SELECT count(*) FROM jobs WHERE status = 'succeeded'`
  );
  const succeeded = parseInt(succeededRows[0].count, 10);

  console.log(`total log entries: ${totalProcessed}`);
  console.log(`jobs marked succeeded: ${succeeded}`);
  console.log(`unique jobs double-claimed: ${duplicates.length}`);

  if (duplicates.length === 0) {
    console.log("\n✅ PASS — no job was ever completed by more than one worker.");
  } else {
    console.log("\n❌ FAIL — the following jobs were completed more than once:");
    for (const row of duplicates) {
      console.log(`  job ${row.job_id}: completed ${row.times_completed}x by ${row.workers}`);
    }
  }

  await pool.end();
}

main().catch((err) => {
  console.error("check failed:", err);
  process.exit(1);
});
