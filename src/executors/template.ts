import { TerminalError } from "../handlers/errors";

// Fills a job type's config with values from the job being run.
//
//   {{payload.to}}        a field of the job's payload (dot path; array
//                         indexes as numbers: payload.items.0)
//   {{payload}}           the whole payload
//   {{job.id}} {{job.type}} {{job.attempt}}
//   {{secret.SLACK}}      the worker's env var TQ_SECRET_SLACK
//   {{item}} {{index}}    the current element, in a fanout's child template
//
// Filters: {{payload.q | url}} (encodeURIComponent), {{payload.x | json}}.
//
// It is substitution, never evaluation: there is no expression syntax,
// so a payload can't make the worker run anything.
//
// A string that is EXACTLY one placeholder (no filter, nothing around it)
// is replaced by the raw value, keeping its type: "{{payload.items}}"
// becomes the array itself, "{{payload.amount}}" stays a number. Anywhere
// else values are stringified into the surrounding text.
//
// A missing value is a TerminalError: retrying the same payload can't
// make the field appear. Same for a missing secret (fix the worker's env,
// then replay the dead letter).
//
// Secrets are read only from TQ_SECRET_* variables, so a job type (which
// anyone with the dashboard can edit) can't read DATABASE_URL or any
// other worker setting by naming it.

export interface TemplateScope {
  payload: unknown;
  job: { id: string; type: string; attempt: number };
  item?: unknown;
  index?: number;
}

export const SECRET_ENV_PREFIX = "TQ_SECRET_";

const PLACEHOLDER = /\{\{\s*([A-Za-z_][\w-]*(?:\.[\w-]+)*)\s*(?:\|\s*([a-z]+)\s*)?\}\}/g;
const WHOLE = /^\{\{\s*([A-Za-z_][\w-]*(?:\.[\w-]+)*)\s*\}\}$/;

export class TemplateError extends TerminalError {
  constructor(message: string) {
    super(`template: ${message}`);
    this.name = "TemplateError";
  }
}

// Renders every string inside `template` (objects and arrays are walked;
// keys are left alone; numbers/booleans/null pass through).
export function render(template: unknown, scope: TemplateScope): unknown {
  if (typeof template === "string") return renderStringValue(template, scope);
  if (Array.isArray(template)) return template.map((t) => render(t, scope));
  if (template !== null && typeof template === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(template)) out[k] = render(v, scope);
    return out;
  }
  return template;
}

// Like render, but the result is always a string (for URLs, subjects...).
export function renderString(template: string, scope: TemplateScope): string {
  return stringify(renderStringValue(template, scope));
}

// Lists the placeholders a template uses (for validation and the UI).
export function placeholders(template: unknown): string[] {
  const found = new Set<string>();
  const walk = (t: unknown) => {
    if (typeof t === "string") for (const m of t.matchAll(PLACEHOLDER)) found.add(m[1]);
    else if (Array.isArray(t)) t.forEach(walk);
    else if (t !== null && typeof t === "object") Object.values(t).forEach(walk);
  };
  walk(template);
  return [...found];
}

export const FILTERS = ["url", "json"] as const;

function renderStringValue(template: string, scope: TemplateScope): unknown {
  const whole = WHOLE.exec(template);
  if (whole) return lookup(whole[1], scope);
  return template.replace(PLACEHOLDER, (_m, path: string, filter?: string) => {
    const value = lookup(path, scope);
    if (filter === undefined) return stringify(value);
    if (filter === "url") return encodeURIComponent(stringify(value));
    if (filter === "json") return JSON.stringify(value) ?? "null";
    throw new TemplateError(`unknown filter '${filter}' (use ${FILTERS.join(" or ")})`);
  });
}

function lookup(path: string, scope: TemplateScope): unknown {
  const [root, ...rest] = path.split(".");
  let value: unknown;
  switch (root) {
    case "payload":
      value = scope.payload;
      break;
    case "job":
      value = scope.job;
      break;
    case "item":
      if (!("item" in scope)) throw new TemplateError(`{{item}} is only available in a fanout's child template`);
      value = scope.item;
      break;
    case "index":
      if (scope.index === undefined) throw new TemplateError(`{{index}} is only available in a fanout's child template`);
      if (rest.length) throw new TemplateError(`{{index}} has no fields`);
      return scope.index;
    case "secret": {
      if (rest.length !== 1) throw new TemplateError(`use {{secret.NAME}}, got {{${path}}}`);
      const v = process.env[SECRET_ENV_PREFIX + rest[0]];
      if (v === undefined) throw new TemplateError(`secret '${rest[0]}' is not set on this worker (env ${SECRET_ENV_PREFIX}${rest[0]})`);
      return v;
    }
    default:
      throw new TemplateError(`unknown placeholder root '${root}' in {{${path}}} (use payload, job, secret, item or index)`);
  }
  for (const seg of rest) {
    if (value === null || typeof value !== "object" || !(seg in (value as object))) {
      throw new TemplateError(`{{${path}}} is missing (no '${seg}')`);
    }
    value = (value as Record<string, unknown>)[seg];
  }
  if (value === undefined) throw new TemplateError(`{{${path}}} is missing`);
  return value;
}

function stringify(value: unknown): string {
  if (value === null || value === undefined) return "";
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return JSON.stringify(value);
}
