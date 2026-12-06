import { CronExpressionParser } from "cron-parser";

// Pure cron math: no DB, no clock of its own. Callers pass "after" from
// the database clock, so a schedule's slots never drift with the app
// server's clock (the same rule as run_at and lease expiry).
//
// Expressions are standard 5-field cron (minute granularity), or
// 6-field with a leading seconds field. Times are evaluated in
// `timezone` (IANA name), so "0 9 * * *" in America/New_York stays at
// 9am local across DST changes.

export class InvalidScheduleError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "InvalidScheduleError";
  }
}

// First fire time STRICTLY after `after`.
export function nextFireTime(cronExpr: string, timezone: string, after: Date): Date {
  return CronExpressionParser.parse(cronExpr, { currentDate: after, tz: timezone }).next().toDate();
}

// Throws InvalidScheduleError with a human-readable reason; returns the
// next fire time after `from` so callers can show it.
export function validateSchedule(cronExpr: string, timezone: string, from = new Date()): Date {
  const fields = cronExpr.trim().split(/\s+/).length;
  if (fields !== 5 && fields !== 6) {
    throw new InvalidScheduleError(
      `cron expression must have 5 fields (min hour dom mon dow) or 6 (with leading seconds), got ${fields}`
    );
  }
  try {
    // Intl rejects unknown zones with a clear RangeError; cron-parser
    // only fails later, with an unhelpful "Invalid Date".
    new Intl.DateTimeFormat("en-US", { timeZone: timezone });
  } catch {
    throw new InvalidScheduleError(`unknown timezone '${timezone}' (use an IANA name like 'UTC' or 'Europe/Berlin')`);
  }
  try {
    return nextFireTime(cronExpr, timezone, from);
  } catch (err) {
    // Covers syntax/range errors and expressions that never fire.
    throw new InvalidScheduleError(`invalid cron expression '${cronExpr}': ${(err as Error).message}`);
  }
}
