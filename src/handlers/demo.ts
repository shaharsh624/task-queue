import { sleep } from "../util/sleep";
import { HandlerRegistry } from "./registry";

// Stand-in handlers until real ones exist: they just simulate work for
// PROCESS_TIME_MS. They cover the job types the rest of the repo
// already enqueues (CLI default, dashboard default, stress-test seed).

const PROCESS_TIME_MS = (() => {
  const raw = process.env.PROCESS_TIME_MS;
  const n = raw === undefined || raw === "" ? 500 : Number(raw);
  if (!Number.isInteger(n) || n < 0) {
    console.error(`PROCESS_TIME_MS must be an integer >= 0, got "${raw}"`);
    process.exit(1);
  }
  return n;
})();

export function registerDemoHandlers(registry: HandlerRegistry): void {
  const simulateWork = async (_payload: unknown, ctx: { signal: AbortSignal }) => {
    await sleep(PROCESS_TIME_MS, ctx.signal);
  };
  registry.register("example.job", simulateWork);
  registry.register("email.send", simulateWork);
  registry.register("stress.test", simulateWork);
}
