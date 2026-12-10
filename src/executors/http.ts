import { Agent, Headers, fetch as undiciFetch, type Response } from "undici";
import { RetryAfterError, TerminalError } from "../handlers/errors";
import { ExecRun, OUTPUT_LIMIT, snippet } from "./context";
import { BlockedDestinationError, NetPolicy, checkUrl, guardedLookup, netPolicyFromEnv } from "./netPolicy";
import { render, renderString } from "./template";
import { HttpConfig } from "./validate";

// kind 'http': one HTTP request per run.
//
// Outcome policy (the part that matters under retries):
//   * success: status in successStatus (default 2xx) -> the response is
//     the job's result.
//   * retryable: network error, timeout, and statuses in retryStatus
//     (default 408, 429, 5xx). These can succeed later. If the response
//     says when (Retry-After, seconds or an HTTP date), the retry waits
//     at least that long (Phase 10).
//   * terminal: every other status (400, 401, 404, 422...). The same
//     request will get the same answer; dead-letter it now instead of
//     spending the retry budget. Also terminal: a destination the
//     network policy refuses (netPolicy.ts), at the start or on any
//     redirect hop.
//
// Duplicates: at-least-once delivery means the same job's request can be
// sent twice (worker crash after sending, lease lost mid-request). Every
// request carries Idempotency-Key: <jobId>:http, the same on every
// delivery, so a downstream that deduplicates on it (Stripe and most
// payment/messaging APIs do) applies it once. A downstream that doesn't
// will see duplicates; that's the honest limit of HTTP side effects.
//
// Redirects are followed by hand (max 5), so each hop goes through
// checkUrl() like the first request. When a hop changes origin, the
// headers from the type's config are dropped (except content-type,
// accept and the idempotency key): they may carry a secret meant only
// for the first host. 303, and 301/302 after a POST, switch to GET
// without a body, like browsers do.

const MAX_REDIRECTS = 5;
const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
const KEEP_ACROSS_ORIGINS = new Set(["content-type", "accept"]);

// One connection pool per policy (in practice one per worker): the
// guarded resolver is installed at the socket level, so every new
// connection, including one opened for a redirect, is checked.
const agents = new Map<string, Agent>();
function agentFor(policy: NetPolicy): Agent {
  const key = JSON.stringify(policy);
  let agent = agents.get(key);
  if (!agent) {
    agent = new Agent({ connect: { lookup: guardedLookup(policy) } });
    agents.set(key, agent);
  }
  return agent;
}

export interface HttpResult {
  status: number;
  headers: Record<string, string>;
  body: unknown; // parsed JSON when the response is JSON, else text
  truncated: boolean;
  durationMs: number;
}

// Response headers worth keeping in the result (the rest are noise).
const KEEP_HEADERS = ["content-type", "location", "etag", "retry-after", "x-request-id"];

export async function runHttp(run: ExecRun, config: Record<string, unknown>): Promise<HttpResult> {
  const c = render(config, run.scope) as unknown as HttpConfig;
  let method = (c.method ?? "POST").toUpperCase();
  const policy = netPolicyFromEnv();

  let url: URL;
  try {
    url = new URL(renderString(config.url as string, run.scope));
  } catch {
    throw new TerminalError(`http: url is not a valid URL after filling the template`);
  }
  for (const [k, v] of Object.entries(c.query ?? {})) url.searchParams.set(k, String(v));

  const headers = new Headers();
  for (const [k, v] of Object.entries(c.headers ?? {})) headers.set(k, String(v));
  const idemHeader = c.idempotencyHeader === undefined ? "Idempotency-Key" : c.idempotencyHeader;
  if (idemHeader !== false && !headers.has(idemHeader)) {
    headers.set(idemHeader, run.ctx.effectKey("http"));
  }

  let body: string | undefined;
  if (c.body !== undefined) {
    if (typeof c.body === "string") body = c.body;
    else {
      body = JSON.stringify(c.body);
      if (!headers.has("content-type")) headers.set("content-type", "application/json");
    }
  }

  // Never put the full URL in messages: its query string may carry a
  // secret filled from {{secret.X}}. Host + path is enough to debug.
  const where = `${method} ${url.host}${url.pathname}`;
  const started = Date.now();
  let res: Response;
  let current = url;
  for (let hop = 0; ; hop++) {
    try {
      checkUrl(current, policy);
    } catch (err) {
      if (err instanceof BlockedDestinationError) {
        throw new BlockedDestinationError(`http: ${hop === 0 ? where : `${where} redirected to ${current.host}`}: ${err.message}`);
      }
      throw err;
    }
    try {
      res = await undiciFetch(current, {
        method,
        headers,
        body,
        signal: run.ctx.signal,
        redirect: "manual",
        dispatcher: agentFor(policy),
      });
    } catch (err) {
      if (run.ctx.signal.aborted) throw run.ctx.signal.reason ?? err;
      const blockedBy = findCause(err, BlockedDestinationError);
      if (blockedBy) throw new BlockedDestinationError(`http: ${where}: ${blockedBy.message}`);
      const cause = (err as { cause?: { code?: string; message?: string } }).cause;
      throw new Error(`http: ${where} failed: ${cause?.code ?? cause?.message ?? (err as Error).message}`);
    }

    const location = res.headers.get("location");
    if (c.followRedirects === false || !REDIRECT_STATUSES.has(res.status) || !location) break;
    await res.body?.cancel().catch(() => {});
    if (hop + 1 > MAX_REDIRECTS) throw new TerminalError(`http: ${where}: more than ${MAX_REDIRECTS} redirects`);
    let next: URL;
    try {
      next = new URL(location, current);
    } catch {
      throw new TerminalError(`http: ${where}: redirect to an invalid URL`);
    }
    if (res.status === 303 || ((res.status === 301 || res.status === 302) && method === "POST")) {
      method = method === "HEAD" ? "HEAD" : "GET";
      body = undefined;
      headers.delete("content-type");
    }
    if (next.origin !== current.origin) {
      for (const name of Object.keys(c.headers ?? {})) {
        const lower = name.toLowerCase();
        if (!KEEP_ACROSS_ORIGINS.has(lower) && (idemHeader === false || lower !== idemHeader.toLowerCase())) {
          headers.delete(name);
        }
      }
    }
    current = next;
  }

  const max = c.maxResponseBytes ?? OUTPUT_LIMIT;
  const { text, truncated } = await readCapped(res, max);
  const durationMs = Date.now() - started;

  const isSuccess = c.successStatus ? c.successStatus.includes(res.status) : res.status >= 200 && res.status < 300;
  if (!isSuccess) {
    const msg = `http: ${where} returned ${res.status}${text ? `: ${snippet(text, 200)}` : ""}`;
    const retryable = c.retryStatus
      ? c.retryStatus.includes(res.status)
      : res.status === 408 || res.status === 429 || res.status >= 500;
    if (!retryable) throw new TerminalError(msg);
    const waitMs = parseRetryAfter(res.headers.get("retry-after"), Date.now());
    throw waitMs !== undefined && waitMs > 0 ? new RetryAfterError(`${msg} (Retry-After ${Math.ceil(waitMs / 1000)}s)`, waitMs) : new Error(msg);
  }

  const keep: Record<string, string> = {};
  for (const h of KEEP_HEADERS) {
    const v = res.headers.get(h);
    if (v !== null) keep[h] = v;
  }
  let parsed: unknown = text;
  if (!truncated && /\bjson\b/i.test(res.headers.get("content-type") ?? "") && text !== "") {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = text; // says JSON, isn't: keep the text rather than fail a 2xx
    }
  }
  return { status: res.status, headers: keep, body: parsed, truncated, durationMs };
}

// Retry-After is either delay-seconds ("120") or an HTTP date. Returns
// the wait in ms, or undefined when absent or unparseable. A date is
// read against this machine's clock: skew shifts it by the skew, which
// is fine for a lower bound on a retry.
export function parseRetryAfter(value: string | null, nowMs: number): number | undefined {
  if (value === null) return undefined;
  const v = value.trim();
  if (/^\d+$/.test(v)) return Number(v) * 1000;
  const at = Date.parse(v);
  if (Number.isNaN(at)) return undefined;
  return Math.max(0, at - nowMs);
}

// fetch wraps socket errors ("fetch failed", cause: the real error), and
// undici may wrap once more.
function findCause<T extends Error>(err: unknown, type: new (...args: never[]) => T): T | null {
  for (let e = err, depth = 0; e && depth < 5; e = (e as { cause?: unknown }).cause, depth++) {
    if (e instanceof type) return e;
  }
  return null;
}

// Reads at most `max` bytes of the body, then stops downloading.
async function readCapped(res: Response, max: number): Promise<{ text: string; truncated: boolean }> {
  if (!res.body) return { text: "", truncated: false };
  const reader = res.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  let truncated = false;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (size + value.byteLength > max) {
      chunks.push(value.subarray(0, max - size));
      size = max;
      truncated = true;
      await reader.cancel().catch(() => {});
      break;
    }
    chunks.push(value);
    size += value.byteLength;
  }
  return { text: Buffer.concat(chunks).toString("utf8"), truncated };
}
