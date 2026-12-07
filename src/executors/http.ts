import { TerminalError } from "../handlers/errors";
import { ExecRun, OUTPUT_LIMIT, snippet } from "./context";
import { render, renderString } from "./template";
import { HttpConfig } from "./validate";

// kind 'http': one HTTP request per run.
//
// Outcome policy (the part that matters under retries):
//   * success: status in successStatus (default 2xx) -> the response is
//     the job's result.
//   * retryable: network error, timeout, and statuses in retryStatus
//     (default 408, 429, 5xx). These can succeed later.
//   * terminal: every other status (400, 401, 404, 422...). The same
//     request will get the same answer; dead-letter it now instead of
//     spending the retry budget.
//
// Duplicates: at-least-once delivery means the same job's request can be
// sent twice (worker crash after sending, lease lost mid-request). Every
// request carries Idempotency-Key: <jobId>:http, the same on every
// delivery, so a downstream that deduplicates on it (Stripe and most
// payment/messaging APIs do) applies it once. A downstream that doesn't
// will see duplicates; that's the honest limit of HTTP side effects.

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
  const method = (c.method ?? "POST").toUpperCase();

  let url: URL;
  try {
    url = new URL(renderString(config.url as string, run.scope));
  } catch {
    throw new TerminalError(`http: url is not a valid URL after filling the template`);
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new TerminalError(`http: only http and https URLs are allowed, got ${url.protocol}`);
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
  try {
    res = await fetch(url, { method, headers, body, signal: run.ctx.signal, redirect: "follow" });
  } catch (err) {
    if (run.ctx.signal.aborted) throw run.ctx.signal.reason ?? err;
    const cause = (err as { cause?: { code?: string; message?: string } }).cause;
    throw new Error(`http: ${where} failed: ${cause?.code ?? cause?.message ?? (err as Error).message}`);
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
    throw retryable ? new Error(msg) : new TerminalError(msg);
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
