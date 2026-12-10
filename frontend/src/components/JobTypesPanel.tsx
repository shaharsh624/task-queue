import { useEffect, useState, type FormEvent } from "react";
import { api } from "../api";
import { useCan } from "../auth";
import { JOB_TYPE_KINDS, type JobType, type JobTypeCatalog, type JobTypeKind } from "../types";

// Job types (Phase 9): what can be enqueued, and how it runs. A 'code'
// type is a handler that lives in the worker's code; every other kind
// is configured right here and run by a built-in executor, with
// {{placeholders}} filled from each job's payload.
//
// The config is edited as JSON, starting from a template per kind. The
// API validates it with the same rules the worker applies at run time
// and its message (listing every problem) is shown as-is.

const KIND_LABEL: Record<JobTypeKind, string> = {
  code: "code",
  http: "HTTP",
  email: "email",
  script: "script",
  sql: "SQL",
  fanout: "fanout",
};

interface Preset {
  label: string;
  kind: JobTypeKind;
  config: (c: JobTypeCatalog | null) => Record<string, unknown>;
  description: string;
}

const PRESETS: Preset[] = [
  {
    label: "HTTP request (JSON)",
    kind: "http",
    description: "POST a JSON body to an API",
    config: () => ({
      method: "POST",
      url: "https://example.com/api/orders/{{payload.orderId}}/notify",
      headers: { Authorization: "Bearer {{secret.API_TOKEN}}" },
      body: { orderId: "{{payload.orderId}}", status: "{{payload.status}}" },
    }),
  },
  {
    label: "Slack message",
    kind: "http",
    description: "Post a message to a Slack incoming webhook",
    config: () => ({ method: "POST", url: "{{secret.SLACK_WEBHOOK_URL}}", body: { text: "{{payload.text}}" } }),
  },
  {
    label: "Email",
    kind: "email",
    description: "Send an email over SMTP",
    config: () => ({
      to: "{{payload.to}}",
      subject: "Hello {{payload.name}}",
      text: "Hi {{payload.name}},\n\nYour report is ready.",
    }),
  },
  {
    label: "Run a script",
    kind: "script",
    description: "Run a script from the scripts folder (payload on stdin)",
    config: (c) => ({ script: c?.scripts[0] ?? "hello.js", args: [] }),
  },
  {
    label: "Saved SQL query",
    kind: "sql",
    description: "Run a saved query; writes happen exactly once per job",
    config: (c) => ({ query: c?.queries[0] ?? "jobs-by-status.sql", params: ["{{payload.jobType}}"] }),
  },
  {
    label: "Fan out",
    kind: "fanout",
    description: "Create one child job per item",
    config: () => ({ jobType: "example.job", items: "{{payload.items}}", payload: { item: "{{item}}", index: "{{index}}" } }),
  },
  { label: "Code handler", kind: "code", description: "Handler registered in the worker's code", config: () => ({}) },
];

export function JobTypesPanel({
  types,
  onChanged,
  onUse,
}: {
  types: JobType[] | null;
  onChanged: (msg: { kind: "ok" | "error"; text: string }) => void;
  onUse: (name: string) => void;
}) {
  const [busy, setBusy] = useState<string | null>(null);
  // null = closed, "" = creating, a name = editing that type
  const [editing, setEditing] = useState<string | null>(null);
  const can = useCan();

  async function act(name: string, fn: () => Promise<unknown>, okText: string) {
    setBusy(name);
    try {
      await fn();
      onChanged({ kind: "ok", text: okText });
    } catch (err) {
      onChanged({ kind: "error", text: (err as Error).message });
    } finally {
      setBusy(null);
    }
  }

  const current = editing ? (types?.find((t) => t.name === editing) ?? null) : null;

  return (
    <section className="card schedules job-types">
      <div className="schedules-head">
        <h2>Job types</h2>
        {can("admin") && (
          <button className="btn btn-small" onClick={() => setEditing(editing === null ? "" : null)}>
            {editing === null ? "New" : "Close"}
          </button>
        )}
      </div>

      {editing !== null && (
        <JobTypeForm
          key={editing || "new"}
          existing={current}
          onSaved={(name) => {
            setEditing(null);
            onChanged({ kind: "ok", text: `Saved job type ${name}` });
          }}
        />
      )}

      {types === null ? (
        <div className="empty small">Loading…</div>
      ) : types.length === 0 ? (
        <div className="empty small">No job types yet. The API only accepts jobs of a known type.</div>
      ) : (
        <ul className="schedule-list">
          {types.map((t) => (
            <li key={t.name} className={t.paused ? "is-paused" : ""}>
              <div className="schedule-main">
                <span className="schedule-name">
                  {t.name} <span className="kind" data-kind={t.kind}>{KIND_LABEL[t.kind]}</span>
                </span>
                {t.description && <span className="schedule-meta">{t.description}</span>}
                <span className="schedule-meta">
                  {t.paused ? "paused · " : ""}
                  {summary(t)}
                </span>
              </div>
              <div className="schedule-actions type-actions">
                {can("operator") && (
                <button className="btn btn-small" title="Pick this type in the enqueue form" onClick={() => onUse(t.name)}>
                  Use
                </button>
                )}
                {can("admin") && (
                <button className="btn btn-small" onClick={() => setEditing(t.name)}>
                  Edit
                </button>
                )}
                {can("operator") && (
                <button
                  className="btn btn-small"
                  disabled={busy === t.name}
                  title={t.paused ? "Workers will claim this type's jobs again" : "Workers stop claiming this type's jobs; they stay pending"}
                  onClick={() => act(t.name, () => api.setJobTypePaused(t.name, !t.paused), `${t.paused ? "Resumed" : "Paused"} ${t.name}`)}
                >
                  {t.paused ? "Resume" : "Pause"}
                </button>
                )}
                {can("admin") && (
                <button
                  className="btn btn-small btn-danger"
                  disabled={busy === t.name}
                  onClick={() => {
                    if (window.confirm(`Delete job type '${t.name}'? Existing jobs are kept, but pending ones will dead-letter when they run, and the API will refuse new ones.`)) {
                      void act(t.name, () => api.deleteJobType(t.name), `Deleted ${t.name}`);
                    }
                  }}
                >
                  Delete
                </button>
                )}
              </div>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

// One line saying what the type does, from its config.
function summary(t: JobType): string {
  const c = t.config as Record<string, any>;
  const target = (() => {
    switch (t.kind) {
      case "http":
        return `${c.method ?? "POST"} ${c.url}`;
      case "email":
        return `to ${Array.isArray(c.to) ? c.to.join(", ") : c.to}`;
      case "script":
        return c.script;
      case "sql":
        return `${c.query}${c.connection && c.connection !== "queue" ? ` @ ${c.connection}` : ""}`;
      case "fanout":
        return `→ ${c.jobType}`;
      default:
        return "handler in code";
    }
  })();
  const retry = t.retryBaseMs != null || t.retryMaxMs != null ? ` · retry ${(t.retryBaseMs ?? 2000) / 1000}s..${(t.retryMaxMs ?? 300_000) / 1000}s` : "";
  return `${target} · ${t.timeoutMs / 1000}s timeout · ${t.defaultMaxAttempts} attempts${retry}`;
}

function JobTypeForm({ existing, onSaved }: { existing: JobType | null; onSaved: (name: string) => void }) {
  const [catalog, setCatalog] = useState<JobTypeCatalog | null>(null);
  const [name, setName] = useState(existing?.name ?? "");
  const [kind, setKind] = useState<JobTypeKind>(existing?.kind ?? "http");
  const [config, setConfig] = useState(() =>
    JSON.stringify(existing ? existing.config : PRESETS[0].config(null), null, 2)
  );
  const [description, setDescription] = useState(existing?.description ?? PRESETS[0].description);
  const [timeoutSec, setTimeoutSec] = useState(String((existing?.timeoutMs ?? 30_000) / 1000));
  const [priority, setPriority] = useState(String(existing?.defaultPriority ?? 0));
  const [maxAttempts, setMaxAttempts] = useState(String(existing?.defaultMaxAttempts ?? 5));
  // Blank = the global default (2s base, 5 min cap).
  const [retryBaseSec, setRetryBaseSec] = useState(existing?.retryBaseMs != null ? String(existing.retryBaseMs / 1000) : "");
  const [retryMaxSec, setRetryMaxSec] = useState(existing?.retryMaxMs != null ? String(existing.retryMaxMs / 1000) : "");
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    const ctrl = new AbortController();
    api.jobTypeCatalog(ctrl.signal).then(setCatalog, () => {});
    return () => ctrl.abort();
  }, []);

  let parsed: Record<string, unknown> | null = null;
  let configError: string | null = null;
  try {
    const v = JSON.parse(config);
    if (v === null || typeof v !== "object" || Array.isArray(v)) configError = "config must be a JSON object";
    else parsed = v;
  } catch (e) {
    configError = (e as Error).message;
  }

  function applyPreset(label: string) {
    const p = PRESETS.find((x) => x.label === label);
    if (!p) return;
    setKind(p.kind);
    setConfig(JSON.stringify(p.config(catalog), null, 2));
    if (!description || PRESETS.some((x) => x.description === description)) setDescription(p.description);
  }

  // Put a script or query name into the config being edited.
  function pick(field: "script" | "query", value: string) {
    setConfig(JSON.stringify({ ...(parsed ?? {}), [field]: value }, null, 2));
  }

  async function submit(e: FormEvent) {
    e.preventDefault();
    if (!parsed) return;
    setSaving(true);
    setError(null);
    try {
      await api.putJobType(name.trim(), {
        kind,
        config: parsed,
        description,
        timeoutMs: Math.round(Number(timeoutSec) * 1000),
        defaultPriority: Number(priority),
        defaultMaxAttempts: Number(maxAttempts),
        paused: existing?.paused ?? false,
        retryBaseMs: retryBaseSec.trim() === "" ? null : Math.round(Number(retryBaseSec) * 1000),
        retryMaxMs: retryMaxSec.trim() === "" ? null : Math.round(Number(retryMaxSec) * 1000),
      });
      onSaved(name.trim());
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setSaving(false);
    }
  }

  return (
    <form className="schedule-form" onSubmit={submit}>
      {!existing && (
        <label>
          Start from
          <select onChange={(e) => applyPreset(e.target.value)} defaultValue={PRESETS[0].label}>
            {PRESETS.map((p) => (
              <option key={p.label}>{p.label}</option>
            ))}
          </select>
        </label>
      )}
      <div className="row-fields two">
        <label>
          Name
          <input
            value={name}
            onChange={(e) => setName(e.target.value)}
            required
            maxLength={100}
            disabled={existing !== null}
            placeholder="e.g. orders.notify"
          />
        </label>
        <label>
          Kind
          <select value={kind} onChange={(e) => setKind(e.target.value as JobTypeKind)}>
            {JOB_TYPE_KINDS.map((k) => (
              <option key={k} value={k}>
                {KIND_LABEL[k]}
              </option>
            ))}
          </select>
        </label>
      </div>
      <label>
        Description
        <input value={description} onChange={(e) => setDescription(e.target.value)} maxLength={500} />
      </label>
      <label>
        Config (JSON)
        <textarea
          className="mono"
          rows={9}
          value={config}
          onChange={(e) => setConfig(e.target.value)}
          aria-invalid={configError !== null}
          spellCheck={false}
        />
        {configError && <span className="field-error">{configError}</span>}
      </label>
      {kind === "script" && catalog && (
        <Picker label="Scripts" items={catalog.scripts} onPick={(s) => pick("script", s)} empty="no scripts in the scripts folder" />
      )}
      {kind === "sql" && catalog && (
        <Picker label="Saved queries" items={catalog.queries} onPick={(q) => pick("query", q)} empty="no .sql files in the queries folder" />
      )}
      <span className="hint">
        {"Placeholders: {{payload.field}}, {{job.id}}, {{secret.NAME}} (worker env TQ_SECRET_NAME); in fanout children {{item}}, {{index}}. Filters: | url, | json."}
      </span>
      <div className="row-fields">
        <label>
          Timeout (s)
          <input type="number" min={0.1} max={3600} step={0.1} value={timeoutSec} onChange={(e) => setTimeoutSec(e.target.value)} />
        </label>
        <label>
          Priority
          <input type="number" step={1} value={priority} onChange={(e) => setPriority(e.target.value)} />
        </label>
        <label>
          Attempts
          <input type="number" min={1} max={100} step={1} value={maxAttempts} onChange={(e) => setMaxAttempts(e.target.value)} />
        </label>
      </div>
      <div className="row-fields two">
        <label>
          Retry base (s)
          <input type="number" min={0.01} max={3600} step={0.01} placeholder="2 (default)" value={retryBaseSec} onChange={(e) => setRetryBaseSec(e.target.value)} />
        </label>
        <label>
          Retry cap (s)
          <input type="number" min={0.01} max={86400} step={0.01} placeholder="300 (default)" value={retryMaxSec} onChange={(e) => setRetryMaxSec(e.target.value)} />
        </label>
      </div>
      <span className="hint">Retry N waits base × 2^N (up to the cap) plus jitter, or longer if the downstream sent Retry-After.</span>
      {error && <div className="field-error">{error}</div>}
      <button className="btn btn-primary" type="submit" disabled={saving || configError !== null || !name.trim()}>
        {saving ? "Saving…" : existing ? "Save changes" : "Create job type"}
      </button>
    </form>
  );
}

function Picker({ label, items, onPick, empty }: { label: string; items: string[]; onPick: (v: string) => void; empty: string }) {
  return (
    <div className="picker">
      <span className="hint">{label}:</span>
      {items.length === 0 ? (
        <span className="hint">{empty}</span>
      ) : (
        items.map((i) => (
          <button type="button" key={i} className="chip" onClick={() => onPick(i)}>
            {i}
          </button>
        ))
      )}
    </div>
  );
}
