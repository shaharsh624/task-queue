import { TerminalError } from "../handlers/errors";
import { ExecRun } from "./context";
import { render, renderString } from "./template";
import { FanoutConfig } from "./validate";

// kind 'fanout': turns one job into N child jobs, one per item.
//
// Exactly once, by two independent layers (each enough on its own, like
// the scheduler's row lock + slot key):
//   1. The children are inserted inside ctx.once("fanout", ...): the
//      inserts and the ledger row commit together, so a re-delivered
//      parent replays the stored result instead of inserting again.
//   2. Each child's idempotency key is <parentId>:fanout:<index>, so even
//      an insert that somehow ran twice returns the existing child.
//
// Children are ordinary jobs (same insert path as enqueue()): they get
// their type's defaults, can be keyed (partitionKey template, e.g.
// "account:{{item.account}}"), and record parent_job_id.
//
// The parent's success means "children created", not "children done".
// Waiting for them is a workflow feature (not built).

export interface FanoutResult {
  jobType: string;
  children: number;
  childIds: string[]; // first 100
  replayed: boolean;
}

export async function runFanout(run: ExecRun, config: Record<string, unknown>): Promise<FanoutResult> {
  const c = config as unknown as FanoutConfig;
  const jobType = renderString(c.jobType, run.scope);
  const items = render(c.items, run.scope);
  if (!Array.isArray(items)) {
    throw new TerminalError(`fanout: items must be a list, got ${items === null ? "null" : typeof items}`);
  }
  const maxItems = c.maxItems ?? 1000;
  if (items.length > maxItems) throw new TerminalError(`fanout: ${items.length} items exceeds maxItems (${maxItems})`);
  if (!(await run.deps.jobTypeExists(jobType))) {
    throw new TerminalError(`fanout: child job type '${jobType}' doesn't exist`);
  }

  // Render every child up front: a bad template fails the whole fanout
  // before anything is inserted, instead of leaving half a batch.
  const children = items.map((item, index) => {
    const scope = { ...run.scope, item, index };
    return {
      payload: render(c.payload ?? "{{item}}", scope),
      partitionKey: c.partitionKey === undefined ? null : renderString(c.partitionKey, scope),
    };
  });

  const { result, replayed } = await run.ctx.once("fanout", async (tx) => {
    const ids: string[] = [];
    for (const [index, child] of children.entries()) {
      if (run.ctx.signal.aborted) throw run.ctx.signal.reason; // rolls back every insert so far
      const job = await tx.enqueue({
        jobType,
        payload: child.payload,
        partitionKey: child.partitionKey,
        priority: c.priority,
        delayMs: c.delayMs,
        parentJobId: run.job.id,
        idempotencyKey: `${run.job.id}:fanout:${index}`,
      });
      ids.push(job.id);
    }
    return { jobType, children: ids.length, childIds: ids.slice(0, 100) };
  });
  return { ...result, replayed };
}
