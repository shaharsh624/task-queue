import { JOB_TYPE_KINDS, JobTypeKind } from "../job/types";
import { BlockedDestinationError, NetPolicy, checkUrl, netPolicyFromEnv } from "./netPolicy";
import { FILTERS, placeholders } from "./template";

// Shape checks for each kind's config. Pure (no I/O, no pg), so the API
// uses it to reject a bad definition with a 400 and the worker uses it
// again before running one (a row may have been written by hand, or by
// an older version). Templates are checked for syntax only: whether
// {{payload.x}} exists is only known when a job runs.
//
// `policy` is the http destination policy (netPolicy.ts), read from the
// environment by default: the API and the workers should share
// HTTP_ALLOWED_HOSTS, but only the worker's check is the real guard.

export interface HttpConfig {
  method: string;
  url: string;
  headers?: Record<string, string>;
  query?: Record<string, string>;
  body?: unknown;
  successStatus?: number[]; // default: any 2xx
  retryStatus?: number[]; // default: 408, 429 and any 5xx
  maxResponseBytes?: number; // default 64 KB
  idempotencyHeader?: string | false; // default "Idempotency-Key"
  followRedirects?: boolean; // default true (each hop re-checked, max 5)
}

export interface EmailConfig {
  to: string | string[];
  cc?: string | string[];
  bcc?: string | string[];
  from?: string;
  replyTo?: string;
  subject: string;
  text?: string;
  html?: string;
}

export interface ScriptConfig {
  script: string; // file name inside SCRIPTS_DIR
  args?: string[];
  env?: Record<string, string>;
  terminalExitCodes?: number[]; // default [64] (EX_USAGE: "bad input, don't retry")
  stdin?: "payload" | "none"; // default "payload" (the job payload as JSON)
}

export interface SqlConfig {
  query: string; // file name inside QUERIES_DIR
  params?: unknown[];
  connection?: string; // default "queue" (this database, exactly-once)
  readOnly?: boolean; // external connections only
  maxRows?: number; // default 100
}

export interface FanoutConfig {
  jobType: string;
  items: unknown; // usually "{{payload.items}}"
  payload?: unknown; // child payload template; default "{{item}}"
  partitionKey?: string;
  priority?: number;
  delayMs?: number;
  maxItems?: number; // default 1000
}

export const HTTP_METHODS = ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"] as const;
export const SCRIPT_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$/;
export const SCRIPT_EXTENSIONS = [".js", ".mjs", ".cjs", ".py", ".ps1", ".sh"] as const;
export const QUERY_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,99}\.sql$/;
export const CONNECTION_NAME_RE = /^[A-Za-z0-9_]{1,50}$/;
export const DEFAULT_TERMINAL_EXIT_CODES = [64];

export class ConfigError extends Error {
  constructor(public readonly problems: string[]) {
    super(problems.join("; "));
    this.name = "ConfigError";
  }
}

// Throws ConfigError listing every problem, or returns the config typed.
export function validateConfig(
  kind: JobTypeKind,
  config: unknown,
  policy: NetPolicy = netPolicyFromEnv()
): Record<string, unknown> {
  const p: string[] = [];
  if (!(JOB_TYPE_KINDS as readonly string[]).includes(kind)) {
    throw new ConfigError([`kind must be one of: ${JOB_TYPE_KINDS.join(", ")}`]);
  }
  if (config === null || typeof config !== "object" || Array.isArray(config)) {
    throw new ConfigError(["config must be a JSON object"]);
  }
  const c = config as Record<string, unknown>;
  switch (kind) {
    case "code":
      break; // the handler lives in code; nothing to configure
    case "http":
      checkHttp(c, p, policy);
      break;
    case "email":
      checkEmail(c, p);
      break;
    case "script":
      checkScript(c, p);
      break;
    case "sql":
      checkSql(c, p);
      break;
    case "fanout":
      checkFanout(c, p);
      break;
  }
  checkTemplates(c, p);
  if (p.length) throw new ConfigError(p);
  return c;
}

function checkHttp(c: Record<string, unknown>, p: string[], policy: NetPolicy) {
  if (!isNonEmptyString(c.url)) p.push("http: url is required");
  else if (!c.url.trimStart().startsWith("{{") && !/^https?:\/\//i.test(c.url)) {
    p.push("http: url must start with http:// or https://");
  } else {
    const problem = staticDestinationProblem(c.url, policy);
    if (problem) p.push(`http: ${problem}`);
  }
  if (c.followRedirects !== undefined && typeof c.followRedirects !== "boolean") {
    p.push("http: followRedirects must be a boolean");
  }
  if (c.method !== undefined && !(HTTP_METHODS as readonly unknown[]).includes(c.method)) {
    p.push(`http: method must be one of ${HTTP_METHODS.join(", ")}`);
  }
  if (c.headers !== undefined && !isStringMap(c.headers)) p.push("http: headers must be an object of strings");
  if (c.query !== undefined && !isStringMap(c.query)) p.push("http: query must be an object of strings");
  if (c.successStatus !== undefined && !isStatusList(c.successStatus)) p.push("http: successStatus must be a list of status codes");
  if (c.retryStatus !== undefined && !isStatusList(c.retryStatus)) p.push("http: retryStatus must be a list of status codes");
  if (c.maxResponseBytes !== undefined && !isIntIn(c.maxResponseBytes, 0, 1024 * 1024)) {
    p.push("http: maxResponseBytes must be an integer between 0 and 1048576");
  }
  if (c.idempotencyHeader !== undefined && c.idempotencyHeader !== false && !isNonEmptyString(c.idempotencyHeader)) {
    p.push("http: idempotencyHeader must be a header name or false");
  }
  if ((c.method === "GET" || c.method === "HEAD") && c.body !== undefined) p.push(`http: ${c.method} can't have a body`);
}

// The destination check, when the scheme and host are literal (the
// path and query may still be templates). A templated host is only
// knowable when a job runs; the worker checks it then.
function staticDestinationProblem(url: string, policy: NetPolicy): string | null {
  const origin = /^(https?:\/\/[^/?#]*)/i.exec(url)?.[1];
  if (!origin || origin.includes("{{")) return null;
  let parsed: URL;
  try {
    parsed = new URL(origin);
  } catch {
    return "url is not a valid URL";
  }
  try {
    checkUrl(parsed, policy);
    return null;
  } catch (err) {
    if (err instanceof BlockedDestinationError) return `url refused: ${err.message}`;
    throw err;
  }
}

function checkEmail(c: Record<string, unknown>, p: string[]) {
  if (!isAddressList(c.to)) p.push("email: to is required (an address or a list of addresses)");
  for (const f of ["cc", "bcc"] as const) if (c[f] !== undefined && !isAddressList(c[f])) p.push(`email: ${f} must be an address or a list`);
  for (const f of ["from", "replyTo"] as const) if (c[f] !== undefined && !isNonEmptyString(c[f])) p.push(`email: ${f} must be a string`);
  if (!isNonEmptyString(c.subject)) p.push("email: subject is required");
  if (c.text === undefined && c.html === undefined) p.push("email: give text, html or both");
  for (const f of ["text", "html"] as const) if (c[f] !== undefined && typeof c[f] !== "string") p.push(`email: ${f} must be a string`);
}

function checkScript(c: Record<string, unknown>, p: string[]) {
  const err = scriptNameProblem(c.script);
  if (err) p.push(`script: ${err}`);
  if (c.args !== undefined && !(Array.isArray(c.args) && c.args.every((a) => typeof a === "string"))) {
    p.push("script: args must be a list of strings");
  }
  if (c.env !== undefined && !isStringMap(c.env)) p.push("script: env must be an object of strings");
  if (c.terminalExitCodes !== undefined && !(Array.isArray(c.terminalExitCodes) && c.terminalExitCodes.every((n) => isIntIn(n, 1, 255)))) {
    p.push("script: terminalExitCodes must be a list of exit codes 1-255");
  }
  if (c.stdin !== undefined && c.stdin !== "payload" && c.stdin !== "none") p.push("script: stdin must be 'payload' or 'none'");
}

// Also used by the script executor at run time, before touching the disk.
export function scriptNameProblem(name: unknown): string | null {
  if (typeof name !== "string" || !SCRIPT_NAME_RE.test(name)) {
    return "script must be a file name in the scripts folder (letters, digits, '.', '_', '-'; no paths)";
  }
  if (name.includes("..")) return "script name can't contain '..'";
  if (!SCRIPT_EXTENSIONS.some((ext) => name.toLowerCase().endsWith(ext))) {
    return `script must end in one of ${SCRIPT_EXTENSIONS.join(", ")}`;
  }
  return null;
}

function checkSql(c: Record<string, unknown>, p: string[]) {
  if (typeof c.query !== "string" || !QUERY_NAME_RE.test(c.query) || c.query.includes("..")) {
    p.push("sql: query must be a .sql file name in the queries folder (no paths)");
  }
  if (c.params !== undefined && !Array.isArray(c.params)) p.push("sql: params must be a list");
  const conn = c.connection ?? "queue";
  if (typeof conn !== "string" || !CONNECTION_NAME_RE.test(conn)) p.push("sql: connection must be a name like 'queue' or 'reporting'");
  if (c.readOnly !== undefined && typeof c.readOnly !== "boolean") p.push("sql: readOnly must be a boolean");
  if (c.readOnly === true && conn === "queue") {
    p.push("sql: readOnly needs an external connection (the queue connection runs inside the exactly-once ledger)");
  }
  if (c.maxRows !== undefined && !isIntIn(c.maxRows, 0, 1000)) p.push("sql: maxRows must be an integer between 0 and 1000");
}

function checkFanout(c: Record<string, unknown>, p: string[]) {
  if (!isNonEmptyString(c.jobType)) p.push("fanout: jobType (the children's type) is required");
  if (c.items === undefined) p.push(`fanout: items is required (a list, or a template like "{{payload.items}}")`);
  else if (!Array.isArray(c.items) && typeof c.items !== "string") p.push("fanout: items must be a list or a template string");
  if (c.partitionKey !== undefined && typeof c.partitionKey !== "string") p.push("fanout: partitionKey must be a string template");
  if (c.priority !== undefined && !isIntIn(c.priority, -1_000_000, 1_000_000)) p.push("fanout: priority must be an integer");
  if (c.delayMs !== undefined && !isIntIn(c.delayMs, 0, 30 * 24 * 3600 * 1000)) p.push("fanout: delayMs must be 0 to 30 days in ms");
  if (c.maxItems !== undefined && !isIntIn(c.maxItems, 1, 10_000)) p.push("fanout: maxItems must be between 1 and 10000");
}

// Placeholder roots and filters are known statically; catch typos at
// save time instead of as a dead letter later.
function checkTemplates(c: Record<string, unknown>, p: string[]) {
  for (const path of placeholders(c)) {
    const root = path.split(".")[0];
    if (!["payload", "job", "secret", "item", "index"].includes(root)) {
      p.push(`template: unknown placeholder {{${path}}} (use payload, job, secret, item or index)`);
    }
  }
  const text = JSON.stringify(c);
  for (const m of text.matchAll(/\{\{[^}]*\|\s*([a-z]+)\s*\}\}/g)) {
    if (!(FILTERS as readonly string[]).includes(m[1])) p.push(`template: unknown filter '${m[1]}' (use ${FILTERS.join(" or ")})`);
  }
}

const isNonEmptyString = (v: unknown): v is string => typeof v === "string" && v.trim() !== "";
const isStringMap = (v: unknown) =>
  v !== null && typeof v === "object" && !Array.isArray(v) && Object.values(v).every((x) => typeof x === "string");
const isIntIn = (v: unknown, min: number, max: number) => Number.isInteger(v) && (v as number) >= min && (v as number) <= max;
const isStatusList = (v: unknown) => Array.isArray(v) && v.length > 0 && v.every((n) => isIntIn(n, 100, 599));
const isAddressList = (v: unknown) =>
  isNonEmptyString(v) || (Array.isArray(v) && v.length > 0 && v.every(isNonEmptyString));
