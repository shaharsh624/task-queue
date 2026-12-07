import { HandlerContext } from "../handlers/registry";
import { Job } from "../job/types";
import { TemplateScope } from "./template";

// What every executor gets for one run.
export interface ExecRun {
  job: Job;
  ctx: HandlerContext; // signal (lease loss or timeout), once(), effectKey()
  scope: TemplateScope; // for rendering the type's config
  deps: ExecutorDeps;
}

// The few things an executor needs from outside itself, injected so the
// executors stay testable in-process and free of worker internals.
export interface ExecutorDeps {
  // Can a job of this type be run by some worker? (A job_types row, or a
  // code handler registered in this process.) Used by fanout to refuse
  // to create children nobody can run.
  jobTypeExists(name: string): Promise<boolean>;
}

// Keeps the last `max` characters of a stream, plus whether anything was
// dropped. Script output and response bodies go through this so a
// chatty process can't eat the worker's memory or bloat jobs.result.
export class TailBuffer {
  private chunks: string[] = [];
  private size = 0;
  truncated = false;
  constructor(private readonly max: number) {}

  push(s: string) {
    this.chunks.push(s);
    this.size += s.length;
    if (this.size > this.max * 2) this.compact();
  }

  toString(): string {
    this.compact();
    return this.chunks.join("");
  }

  private compact() {
    let all = this.chunks.join("");
    if (all.length > this.max) {
      all = all.slice(all.length - this.max);
      this.truncated = true;
    }
    this.chunks = [all];
    this.size = all.length;
  }
}

export const OUTPUT_LIMIT = 64 * 1024;

// Shortens text for error messages (they end up in last_error and logs).
export function snippet(s: string, max = 300): string {
  const one = s.replace(/\s+/g, " ").trim();
  return one.length > max ? `${one.slice(0, max)}...` : one;
}
