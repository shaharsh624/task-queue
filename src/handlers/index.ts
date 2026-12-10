import { registerDemoHandlers } from "./demo";
import { registry } from "./registry";

// The worker's single import for "what can I run". Real handler modules
// get registered here as they're written.
registerDemoHandlers(registry);

export { registry } from "./registry";
export type { HandlerContext, JobHandler } from "./registry";
export { RetryAfterError, TerminalError } from "./errors";
