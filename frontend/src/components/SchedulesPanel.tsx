import { useState, type FormEvent } from "react";
import { api } from "../api";
import { useCan } from "../auth";
import { relative } from "../format";
import type { Schedule } from "../types";

// A healthy scheduler fires a slot within ~1 tick (default 1s); the
// dashboard polls every 2s. Past this, the slot is genuinely stuck.
const OVERDUE_GRACE_MS = 5_000;

// Recurring schedules: list with pause/resume/delete, plus a small form
// that PUTs a schedule by name (create or replace). Validation of the
// cron expression and timezone happens server-side with the same parser
// the scheduler uses; its error message is shown as-is.
export function SchedulesPanel({
  schedules,
  now,
  onChanged,
}: {
  schedules: Schedule[] | null;
  now: number;
  onChanged: (msg: { kind: "ok" | "error"; text: string }) => void;
}) {
  const [busy, setBusy] = useState<string | null>(null);
  const [showForm, setShowForm] = useState(false);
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

  return (
    <section className="card schedules">
      <div className="schedules-head">
        <h2>Schedules</h2>
        {can("admin") && (
          <button className="btn btn-small" onClick={() => setShowForm((v) => !v)}>
            {showForm ? "Close" : "New"}
          </button>
        )}
      </div>

      {showForm && (
        <ScheduleForm
          onSaved={(name) => {
            setShowForm(false);
            onChanged({ kind: "ok", text: `Saved schedule ${name}` });
          }}
        />
      )}

      {schedules === null ? (
        <div className="empty small">Loading…</div>
      ) : schedules.length === 0 ? (
        <div className="empty small">No schedules. A schedule enqueues a job on every cron tick.</div>
      ) : (
        <ul className="schedule-list">
          {schedules.map((s) => (
            <li key={s.id} className={s.enabled ? "" : "is-paused"}>
              <div className="schedule-main">
                <span className="schedule-name">{s.name}</span>
                <span className="mono schedule-cron" title={`timezone ${s.timezone}`}>
                  {s.cronExpr}
                  {s.timezone !== "UTC" && <span className="muted"> · {s.timezone}</span>}
                </span>
                <span className="schedule-meta">
                  → {s.jobType} ·{" "}
                  {s.enabled && s.nextRunAt && new Date(s.nextRunAt).getTime() < now - OVERDUE_GRACE_MS ? (
                    // A due slot that hasn't fired means nothing is
                    // running fireDueSchedules(): say so instead of a
                    // puzzling "next 8s ago".
                    <span className="overdue" title={s.nextRunAt}>
                      overdue {relative(s.nextRunAt, now).replace(" ago", "")}: is a scheduler running?
                    </span>
                  ) : s.enabled ? (
                    <span title={s.nextRunAt ?? ""}>next {relative(s.nextRunAt, now)}</span>
                  ) : (
                    <span>paused</span>
                  )}
                </span>
              </div>
              <div className="schedule-actions">
                {can("operator") && (
                <button
                  className="btn btn-small"
                  disabled={busy === s.name}
                  onClick={() =>
                    act(s.name, () => api.setScheduleEnabled(s.name, !s.enabled), `${s.enabled ? "Paused" : "Resumed"} ${s.name}`)
                  }
                >
                  {s.enabled ? "Pause" : "Resume"}
                </button>
                )}
                {can("admin") && (
                <button
                  className="btn btn-small btn-danger"
                  disabled={busy === s.name}
                  onClick={() => {
                    if (window.confirm(`Delete schedule '${s.name}'? Jobs it already enqueued are kept.`)) {
                      void act(s.name, () => api.deleteSchedule(s.name), `Deleted ${s.name}`);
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

function ScheduleForm({ onSaved }: { onSaved: (name: string) => void }) {
  const [name, setName] = useState("nightly-report");
  const [cronExpr, setCronExpr] = useState("*/5 * * * *");
  const [timezone, setTimezone] = useState(() => Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC");
  const [jobType, setJobType] = useState("example.job");
  const [payload, setPayload] = useState("{}");
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  let parsed: unknown;
  let payloadError: string | null = null;
  try {
    parsed = JSON.parse(payload);
  } catch (e) {
    payloadError = (e as Error).message;
  }

  async function submit(e: FormEvent) {
    e.preventDefault();
    if (payloadError) return;
    setSaving(true);
    setError(null);
    try {
      await api.putSchedule(name, { cronExpr, timezone, jobType, payload: parsed });
      onSaved(name);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setSaving(false);
    }
  }

  return (
    <form className="schedule-form" onSubmit={submit}>
      <label>
        Name
        <input value={name} onChange={(e) => setName(e.target.value)} required maxLength={100} />
      </label>
      <div className="row-fields two">
        <label>
          Cron
          <input className="mono" value={cronExpr} onChange={(e) => setCronExpr(e.target.value)} required />
        </label>
        <label>
          Timezone
          <input value={timezone} onChange={(e) => setTimezone(e.target.value)} />
        </label>
      </div>
      <span className="hint">5 fields (min hour day month weekday), or 6 with leading seconds.</span>
      <label>
        Job type
        <input value={jobType} onChange={(e) => setJobType(e.target.value)} required list="job-type-options" />
      </label>
      <label>
        Payload (JSON)
        <textarea
          className="mono"
          rows={2}
          value={payload}
          onChange={(e) => setPayload(e.target.value)}
          aria-invalid={payloadError !== null}
          spellCheck={false}
        />
        {payloadError && <span className="field-error">{payloadError}</span>}
      </label>
      {error && <div className="field-error">{error}</div>}
      <button className="btn btn-primary" type="submit" disabled={saving || payloadError !== null}>
        {saving ? "Saving…" : "Save schedule"}
      </button>
    </form>
  );
}
