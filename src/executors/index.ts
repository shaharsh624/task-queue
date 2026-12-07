import { TerminalError } from "../handlers/errors";
import { HandlerContext } from "../handlers/registry";
import { Job, JobTypeDef } from "../job/types";
import { ExecutorDeps, ExecRun } from "./context";
import { runEmail } from "./email";
import { runFanout } from "./fanout";
import { runHttp } from "./http";
import { runScript } from "./script";
import { runSql } from "./sql";
import { ConfigError, validateConfig } from "./validate";

// Runs a job whose type is configured as data (job_types row with a
// non-code kind). The worker calls this when no code handler is
// registered for the job's type; whatever it returns becomes the job's
// result, and what it throws follows the usual policy (TerminalError =
// dead-letter now, anything else = retry with backoff).
//
// Worker-only: this pulls in nodemailer and pg. The API imports
// validate.ts and catalog.ts instead.

export type { ExecutorDeps } from "./context";

export async function runJobType(
  def: JobTypeDef,
  job: Job,
  ctx: HandlerContext,
  deps: ExecutorDeps
): Promise<unknown> {
  try {
    validateConfig(def.kind, def.config);
  } catch (err) {
    if (err instanceof ConfigError) throw new TerminalError(`job type '${def.name}' has an invalid config: ${err.message}`);
    throw err;
  }
  const run: ExecRun = {
    job,
    ctx,
    deps,
    scope: { payload: job.payload, job: { id: job.id, type: job.jobType, attempt: job.attempts } },
  };
  switch (def.kind) {
    case "http":
      return runHttp(run, def.config);
    case "email":
      return runEmail(run, def.config);
    case "script":
      return runScript(run, def.config);
    case "sql":
      return runSql(run, def.config, def.timeoutMs);
    case "fanout":
      return runFanout(run, def.config);
    case "code":
      throw new TerminalError(`no handler registered for job type '${job.jobType}' (type is kind 'code')`);
  }
}
