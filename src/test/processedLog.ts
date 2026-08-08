import { Pool } from "pg";

// Test-only instrumentation — records which worker completed which job,
// so a stress test can later ask "did any job get completed more than
// once?" This table and this function have no role in the actual
// task-queue system; they exist purely to make double-claims observable
// and provable, rather than something we'd only notice if it happened
// to cause a visible crash.
export async function logProcessed(pool: Pool, jobId: string, workerId: string): Promise<void> {
  await pool.query(`INSERT INTO processed_by_log (job_id, worker_id) VALUES ($1, $2)`, [
    jobId,
    workerId,
  ]);
}
