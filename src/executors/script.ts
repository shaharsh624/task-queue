import { spawn, spawnSync } from "child_process";
import fs from "fs";
import path from "path";
import { TerminalError } from "../handlers/errors";
import { ExecRun, OUTPUT_LIMIT, TailBuffer, snippet } from "./context";
import { render } from "./template";
import { DEFAULT_TERMINAL_EXIT_CODES, ScriptConfig, scriptNameProblem } from "./validate";

// kind 'script': runs a file from the scripts folder as a child process.
//
// Safety model: a job type can only NAME a script that already sits in
// SCRIPTS_DIR (default <repo>/scripts) and pass it arguments. It can't
// supply code, a path, or a shell command line: no shell is involved
// (spawn with an argument array), so arguments are never parsed as
// commands, whatever the payload contains. Adding a script is a code
// change (put a file in the folder), reviewed like any other.
//
// Contract with the script:
//   stdin   the job payload as JSON (unless stdin: "none")
//   env     TQ_JOB_ID, TQ_JOB_ATTEMPT, TQ_EFFECT_KEY (stable across
//           deliveries: use it as an idempotency key downstream), plus
//           the type's env. The worker's secrets and DB URLs are removed;
//           pass one explicitly with env: { TOKEN: "{{secret.X}}" }.
//   exit 0  success. stdout becomes the result (parsed if it's JSON).
//   exit N  in terminalExitCodes (default 64, EX_USAGE): terminal, the
//           job dead-letters. Any other non-zero: retryable.
//
// Lease loss or timeout kills the script AND everything it started
// (taskkill /T on Windows, the process group elsewhere). Killing only
// the direct child would leave grandchildren running, still doing work
// another delivery is about to redo.
//
// Not covered: if the WORKER itself is killed (kill -9, OOM), its
// running script, or what the script started, can outlive it and
// overlap the redelivery. (On Windows, Node's libuv puts the direct
// child in a kill-on-close job object, so the script itself usually
// dies with the worker; its own subprocesses don't.) Scripts must be
// idempotent, like every handler (invariant 2).

export interface ScriptResult {
  exitCode: number;
  stdout: string;
  stderr: string;
  output: unknown; // stdout parsed as JSON, or null if it isn't JSON
  truncated: boolean;
  durationMs: number;
}

const ROOT = path.resolve(__dirname, "../..");

export function scriptsDir(): string {
  return path.resolve(process.env.SCRIPTS_DIR ?? path.join(ROOT, "scripts"));
}

// Env vars a script must never inherit implicitly.
const HIDDEN_ENV = [/^TQ_SECRET_/i, /^TQ_SQL_/i, /^DATABASE_URL$/i, /^SMTP_URL$/i];

export async function runScript(run: ExecRun, config: Record<string, unknown>): Promise<ScriptResult> {
  const c = render(config, run.scope) as unknown as ScriptConfig;
  const file = resolveScript(c.script);
  const [command, prefix] = interpreterFor(file);

  const env: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v !== undefined && !HIDDEN_ENV.some((re) => re.test(k))) env[k] = v;
  }
  Object.assign(env, c.env ?? {}, {
    TQ_JOB_ID: run.job.id,
    TQ_JOB_ATTEMPT: String(run.job.attempts),
    TQ_EFFECT_KEY: run.ctx.effectKey("script"),
  });

  const started = Date.now();
  const child = spawn(command, [...prefix, file, ...(c.args ?? []).map(String)], {
    cwd: path.dirname(file),
    env,
    stdio: ["pipe", "pipe", "pipe"],
    windowsHide: true,
    // Own process group on Unix, so the whole tree can be killed at once.
    detached: process.platform !== "win32",
  });

  const stdout = new TailBuffer(OUTPUT_LIMIT);
  const stderr = new TailBuffer(OUTPUT_LIMIT);
  child.stdout.setEncoding("utf8").on("data", (s: string) => stdout.push(s));
  child.stderr.setEncoding("utf8").on("data", (s: string) => stderr.push(s));
  child.stdin.on("error", () => {}); // script exited without reading stdin: fine
  child.stdin.end(c.stdin === "none" ? undefined : JSON.stringify(run.job.payload ?? null));

  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null; error?: Error }>((resolve) => {
    child.once("error", (error) => resolve({ code: null, signal: null, error }));
    child.once("close", (code, signal) => resolve({ code, signal }));
  });

  const onAbort = () => killTree(child.pid);
  run.ctx.signal.addEventListener("abort", onAbort, { once: true });
  if (run.ctx.signal.aborted) onAbort();
  let exit;
  try {
    exit = await exited;
  } finally {
    run.ctx.signal.removeEventListener("abort", onAbort);
  }

  if (run.ctx.signal.aborted) throw run.ctx.signal.reason ?? new Error("script: aborted");
  if (exit.error) {
    // Couldn't start (interpreter missing, e.g. no python on PATH):
    // retryable, another worker may have it.
    throw new Error(`script: could not start ${path.basename(file)}: ${exit.error.message}`);
  }

  const out = stdout.toString();
  const err = stderr.toString();
  const durationMs = Date.now() - started;
  if (exit.code !== 0) {
    const how = exit.code === null ? `was killed (${exit.signal})` : `exited with ${exit.code}`;
    const msg = `script: ${path.basename(file)} ${how}${err ? `: ${snippet(err)}` : ""}`;
    const terminalCodes = c.terminalExitCodes ?? DEFAULT_TERMINAL_EXIT_CODES;
    throw exit.code !== null && terminalCodes.includes(exit.code) ? new TerminalError(msg) : new Error(msg);
  }

  let output: unknown = null;
  if (!stdout.truncated && out.trim() !== "") {
    try {
      output = JSON.parse(out);
    } catch {
      output = null; // plain text output: it's in `stdout`
    }
  }
  return { exitCode: 0, stdout: out, stderr: err, output, truncated: stdout.truncated || stderr.truncated, durationMs };
}

// The allowlist check. The name is validated as a bare file name first
// (no separators, no '..'), then the resolved, symlink-free path must
// still be a regular file directly inside the scripts folder.
export function resolveScript(name: unknown): string {
  const problem = scriptNameProblem(name);
  if (problem) throw new TerminalError(`script: ${problem}`);
  const dir = scriptsDir();
  const candidate = path.resolve(dir, name as string);
  let real: string;
  let realDir: string;
  try {
    real = fs.realpathSync(candidate);
    realDir = fs.realpathSync(dir);
  } catch {
    throw new TerminalError(`script: '${name}' not found in the scripts folder`);
  }
  if (path.dirname(real) !== realDir || !fs.statSync(real).isFile()) {
    throw new TerminalError(`script: '${name}' is not a file inside the scripts folder`);
  }
  return real;
}

function interpreterFor(file: string): [string, string[]] {
  const ext = path.extname(file).toLowerCase();
  switch (ext) {
    case ".js":
    case ".mjs":
    case ".cjs":
      return [process.execPath, []];
    case ".py":
      return [process.env.PYTHON ?? (process.platform === "win32" ? "python" : "python3"), []];
    case ".ps1":
      return [process.env.PWSH ?? "pwsh", ["-NoProfile", "-NonInteractive", "-File"]];
    case ".sh":
      return [process.env.BASH ?? "bash", []];
    default:
      throw new TerminalError(`script: no interpreter for '${ext}' files`);
  }
}

// Kills the process and every descendant. Synchronous on Windows
// (taskkill returns once they're gone), immediate elsewhere.
export function killTree(pid: number | undefined): void {
  if (pid === undefined) return;
  if (process.platform === "win32") {
    spawnSync("taskkill", ["/pid", String(pid), "/T", "/F"], { windowsHide: true, stdio: "ignore" });
  } else {
    try {
      process.kill(-pid, "SIGKILL");
    } catch {
      /* already gone */
    }
  }
}
