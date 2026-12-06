import cors from "cors";
import express, { NextFunction, Request, RequestHandler, Response } from "express";
import { JOB_STATUSES, JobStatus, NewJob, TransitionResult } from "../job/types";
import { InvalidScheduleError } from "../schedule/cron";
import { NewSchedule } from "../schedule/types";
import { Store } from "../store/store";
import { renderPrometheus } from "./prometheus";

// Thin HTTP layer over Store. The rule for this file: parse and
// validate input, call exactly one Store method, map the result to a
// status code. No business logic, no SQL, no `pg` — it depends only on
// the Store interface, so it could run against any backend.
//
// Routes:
//   GET  /api/health
//   GET  /api/stats
//   GET  /api/jobs?status=&limit=&offset=
//   GET  /api/jobs/:id
//   POST /api/jobs                 { jobType, payload?, priority?, maxAttempts?, idempotencyKey?, partitionKey?, runAt? | delayMs? }
//   POST /api/jobs/:id/cancel      pending     -> cancelled
//   POST /api/jobs/:id/retry       dead_letter -> pending
//   GET    /api/schedules
//   PUT    /api/schedules/:name    { cronExpr, timezone?, jobType, payload?, priority?, maxAttempts?, enabled? }
//   PATCH  /api/schedules/:name    { enabled }
//   DELETE /api/schedules/:name
//   GET  /api/jobs/:id/events      transition history, oldest first
//   GET  /api/metrics?window=300   queue health snapshot (JSON)
//   POST /api/dead-letter/replay   { jobType?, limit? }  bulk dead_letter -> pending
//   GET  /metrics                  same snapshot, Prometheus text format

export interface AppOptions {
  corsOrigin: string | string[];
}

export function createApp(store: Store, opts: AppOptions) {
  const app = express();
  app.use(cors({ origin: opts.corsOrigin }));
  app.use(express.json({ limit: "256kb" }));

  app.get("/api/health", (_req, res) => {
    res.json({ ok: true });
  });

  app.get(
    "/api/stats",
    asyncHandler(async (_req, res) => {
      res.json(await store.getStats());
    })
  );

  app.get(
    "/api/jobs",
    asyncHandler(async (req, res) => {
      const status = parseStatus(req.query.status);
      const limit = parseIntInRange(req.query.limit, "limit", 1, 200, 50);
      const offset = parseIntInRange(req.query.offset, "offset", 0, Number.MAX_SAFE_INTEGER, 0);
      const page = await store.listJobs({ status, limit, offset });
      res.json({ ...page, limit, offset });
    })
  );

  app.get(
    "/api/jobs/:id",
    asyncHandler(async (req, res) => {
      const job = await store.getById(parseJobId(req.params.id));
      if (!job) throw new HttpError(404, "job not found");
      res.json(job);
    })
  );

  // Every job has at least one event (its insert, or the backfill row
  // for jobs older than the history table), so an empty history means
  // the job doesn't exist. One store call, no separate existence check.
  app.get(
    "/api/jobs/:id/events",
    asyncHandler(async (req, res) => {
      const events = await store.getJobEvents(parseJobId(req.params.id));
      if (events.length === 0) throw new HttpError(404, "job not found");
      res.json(events);
    })
  );

  app.get(
    "/api/metrics",
    asyncHandler(async (req, res) => {
      res.json(await store.getMetrics(parseWindow(req.query.window)));
    })
  );

  app.post(
    "/api/dead-letter/replay",
    asyncHandler(async (req, res) => {
      const b = (req.body ?? {}) as Record<string, unknown>;
      if (typeof b !== "object" || Array.isArray(b)) throw new HttpError(400, "body must be a JSON object");
      let jobType: string | undefined;
      if (b.jobType !== undefined && b.jobType !== null && b.jobType !== "") {
        if (typeof b.jobType !== "string") throw new HttpError(400, "jobType must be a string");
        jobType = b.jobType;
      }
      const limit = parseIntInRange(b.limit, "limit", 1, 1000, 100);
      const jobs = await store.replayDeadLetters({ jobType, limit });
      res.json({ replayed: jobs.length, jobIds: jobs.map((j) => j.id) });
    })
  );

  // Outside /api on purpose: /metrics is the conventional scrape path.
  app.get(
    "/metrics",
    asyncHandler(async (req, res) => {
      const text = renderPrometheus(await store.getMetrics(parseWindow(req.query.window)));
      res.type("text/plain; version=0.0.4; charset=utf-8").send(text);
    })
  );

  app.post(
    "/api/jobs",
    asyncHandler(async (req, res) => {
      const job = await store.enqueue(parseNewJob(req.body));
      res.status(201).json(job);
    })
  );

  app.post(
    "/api/jobs/:id/cancel",
    asyncHandler(async (req, res) => {
      sendTransition(res, await store.cancel(parseJobId(req.params.id)), "cancel", "pending");
    })
  );

  app.post(
    "/api/jobs/:id/retry",
    asyncHandler(async (req, res) => {
      sendTransition(
        res,
        await store.retryDeadLetter(parseJobId(req.params.id)),
        "retry",
        "dead_letter"
      );
    })
  );

  app.get(
    "/api/schedules",
    asyncHandler(async (_req, res) => {
      res.json(await store.listSchedules());
    })
  );

  // PUT, not POST: the name is the identity, and applying the same
  // definition twice is a no-op (declarative, safe to re-run from config).
  app.put(
    "/api/schedules/:name",
    asyncHandler(async (req, res) => {
      const schedule = await store.upsertSchedule(parseNewSchedule(parseScheduleName(req.params.name), req.body));
      res.json(schedule);
    })
  );

  app.patch(
    "/api/schedules/:name",
    asyncHandler(async (req, res) => {
      const enabled = (req.body as { enabled?: unknown } | undefined)?.enabled;
      if (typeof enabled !== "boolean") throw new HttpError(400, "body must be { enabled: boolean }");
      const schedule = await store.setScheduleEnabled(parseScheduleName(req.params.name), enabled);
      if (!schedule) throw new HttpError(404, "schedule not found");
      res.json(schedule);
    })
  );

  app.delete(
    "/api/schedules/:name",
    asyncHandler(async (req, res) => {
      const deleted = await store.deleteSchedule(parseScheduleName(req.params.name));
      if (!deleted) throw new HttpError(404, "schedule not found");
      res.status(204).end();
    })
  );

  app.use("/api", (_req, _res, next) => next(new HttpError(404, "no such route")));
  app.use(errorHandler);

  return app;
}

// ---- async plumbing ----

// Express 4 does not await route handlers: a rejected promise from an
// async handler never reaches the error middleware. Depending on Node's
// unhandled-rejection mode, the request either hangs until the client
// times out or the whole process exits. This wrapper forwards the
// rejection to next(), so every failure ends up in errorHandler below.
function asyncHandler(
  fn: (req: Request, res: Response, next: NextFunction) => Promise<void>
): RequestHandler {
  return (req, res, next) => {
    fn(req, res, next).catch(next);
  };
}

class HttpError extends Error {
  constructor(
    public status: number,
    message: string,
    public details?: Record<string, unknown>
  ) {
    super(message);
  }
}

function errorHandler(err: unknown, _req: Request, res: Response, _next: NextFunction) {
  if (err instanceof HttpError) {
    res.status(err.status).json({ error: err.message, ...err.details });
    return;
  }
  // Bad cron expression or timezone: the store validates with the same
  // parser the scheduler uses, so its message is the authoritative reason.
  if (err instanceof InvalidScheduleError) {
    res.status(400).json({ error: err.message });
    return;
  }
  // body-parser's own errors (malformed JSON, body too large) carry a
  // 4xx `status`; pass those through instead of masking them as 500s.
  const status = (err as { status?: unknown })?.status;
  if (typeof status === "number" && status >= 400 && status < 500) {
    res.status(status).json({ error: (err as Error).message });
    return;
  }
  console.error("unhandled API error:", err);
  res.status(500).json({ error: "internal server error" });
}

function sendTransition(
  res: Response,
  result: TransitionResult,
  action: string,
  requiredStatus: JobStatus
) {
  if (result.ok) {
    res.json(result.job);
    return;
  }
  if (result.reason === "not_found") throw new HttpError(404, "job not found");
  throw new HttpError(
    409,
    `cannot ${action} a job in status '${result.currentStatus}' (must be '${requiredStatus}')`,
    { currentStatus: result.currentStatus }
  );
}

// ---- input parsing ----
// Each parser either returns a clean, typed value or throws a 400. The
// store never sees unvalidated input.

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

// Without this, a malformed id reaches Postgres as an invalid uuid cast
// (error 22P02) and surfaces as a 500.
function parseJobId(raw: string): string {
  if (!UUID_RE.test(raw)) throw new HttpError(400, "id must be a UUID");
  return raw;
}

function parseWindow(raw: unknown): number {
  return parseIntInRange(raw, "window", 10, 24 * 3600, 300);
}

function parseStatus(raw: unknown): JobStatus | undefined {
  if (raw === undefined || raw === "") return undefined;
  if (typeof raw === "string" && (JOB_STATUSES as readonly string[]).includes(raw)) {
    return raw as JobStatus;
  }
  throw new HttpError(400, `status must be one of: ${JOB_STATUSES.join(", ")}`);
}

function parseIntInRange(
  raw: unknown,
  name: string,
  min: number,
  max: number,
  fallback: number
): number {
  if (raw === undefined || raw === "") return fallback;
  const n = typeof raw === "number" ? raw : typeof raw === "string" ? Number(raw) : NaN;
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new HttpError(400, `${name} must be an integer between ${min} and ${max}`);
  }
  return n;
}

function parseNewJob(body: unknown): NewJob {
  if (typeof body !== "object" || body === null || Array.isArray(body)) {
    throw new HttpError(400, "body must be a JSON object");
  }
  const b = body as Record<string, unknown>;

  if (typeof b.jobType !== "string" || b.jobType.trim() === "" || b.jobType.length > 200) {
    throw new HttpError(400, "jobType is required (non-empty string, max 200 chars)");
  }

  let idempotencyKey: string | null = null;
  if (b.idempotencyKey !== undefined && b.idempotencyKey !== null && b.idempotencyKey !== "") {
    if (typeof b.idempotencyKey !== "string" || b.idempotencyKey.length > 200) {
      throw new HttpError(400, "idempotencyKey must be a string (max 200 chars)");
    }
    idempotencyKey = b.idempotencyKey;
  }

  let partitionKey: string | null = null;
  if (b.partitionKey !== undefined && b.partitionKey !== null && b.partitionKey !== "") {
    if (typeof b.partitionKey !== "string" || b.partitionKey.length > 200) {
      throw new HttpError(400, "partitionKey must be a string (max 200 chars)");
    }
    partitionKey = b.partitionKey;
  }

  let runAt: Date | undefined;
  if (b.runAt !== undefined && b.runAt !== null && b.runAt !== "") {
    runAt = typeof b.runAt === "string" ? new Date(b.runAt) : new Date(NaN);
    if (Number.isNaN(runAt.getTime())) {
      throw new HttpError(400, "runAt must be an ISO-8601 timestamp");
    }
  }

  let delayMs: number | undefined;
  if (b.delayMs !== undefined && b.delayMs !== null && b.delayMs !== "") {
    if (runAt) throw new HttpError(400, "pass runAt or delayMs, not both");
    // Up to 30 days. Delay is applied on the database clock, so it's the
    // safer choice for "run in N seconds" than computing runAt yourself.
    delayMs = parseIntInRange(b.delayMs, "delayMs", 0, 30 * 24 * 3600 * 1000, 0);
  }

  return {
    jobType: b.jobType.trim(),
    // Payload is opaque to the queue; any JSON value is fine. Missing
    // becomes {} because the column is NOT NULL.
    payload: b.payload === undefined ? {} : b.payload,
    priority: parseIntInRange(b.priority, "priority", -1_000_000, 1_000_000, 0),
    maxAttempts: parseIntInRange(b.maxAttempts, "maxAttempts", 1, 100, 5),
    idempotencyKey,
    partitionKey,
    runAt,
    delayMs,
  };
}

const SCHEDULE_NAME_RE = /^[a-z0-9][a-z0-9._-]{0,99}$/i;

function parseScheduleName(raw: string): string {
  if (!SCHEDULE_NAME_RE.test(raw)) {
    throw new HttpError(400, "schedule name must be 1-100 chars of letters, digits, '.', '_' or '-'");
  }
  return raw;
}

// Shape checks only. Whether the cron expression and timezone are valid
// is decided by the store (same parser as the scheduler) and surfaces as
// InvalidScheduleError -> 400.
function parseNewSchedule(name: string, body: unknown): NewSchedule {
  if (typeof body !== "object" || body === null || Array.isArray(body)) {
    throw new HttpError(400, "body must be a JSON object");
  }
  const b = body as Record<string, unknown>;
  if (typeof b.cronExpr !== "string" || b.cronExpr.trim() === "") {
    throw new HttpError(400, "cronExpr is required (e.g. '*/5 * * * *')");
  }
  if (typeof b.jobType !== "string" || b.jobType.trim() === "" || b.jobType.length > 200) {
    throw new HttpError(400, "jobType is required (non-empty string, max 200 chars)");
  }
  if (b.timezone !== undefined && typeof b.timezone !== "string") {
    throw new HttpError(400, "timezone must be an IANA name string, e.g. 'UTC'");
  }
  if (b.enabled !== undefined && typeof b.enabled !== "boolean") {
    throw new HttpError(400, "enabled must be a boolean");
  }
  return {
    name,
    cronExpr: b.cronExpr,
    timezone: (b.timezone as string | undefined) || undefined,
    jobType: b.jobType.trim(),
    payload: b.payload === undefined ? {} : b.payload,
    priority: parseIntInRange(b.priority, "priority", -1_000_000, 1_000_000, 0),
    maxAttempts: parseIntInRange(b.maxAttempts, "maxAttempts", 1, 100, 5),
    enabled: b.enabled as boolean | undefined,
  };
}
