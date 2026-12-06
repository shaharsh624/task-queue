// The one signal a handler uses to say "retrying cannot help": bad
// payload, a 4xx from a downstream API, a business rule violation. The
// worker reports it to fail() as non-retryable, which dead-letters the
// job immediately instead of burning its remaining attempts on backoff.
//
// Anything ELSE a handler throws is treated as retryable. Under
// at-least-once delivery, wrongly retrying costs a little time; wrongly
// giving up loses work. So "retryable" is the default and "terminal" is
// opt-in. (No RetryableError class: it would mean the same as throwing
// any plain Error.)
export class TerminalError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TerminalError";
  }
}
