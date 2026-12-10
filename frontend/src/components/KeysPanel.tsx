import { useEffect, useState, type FormEvent } from "react";
import { api } from "../api";
import { useCaller } from "../auth";
import { relative } from "../format";
import { API_ROLES, type ApiKeyInfo, type ApiRole, type CreatedApiKey } from "../types";

// API keys (admin only). A new key is shown once, here, right after it's
// created; the server keeps only its hash.
export function KeysPanel({
  now,
  onChanged,
}: {
  now: number;
  onChanged: (msg: { kind: "ok" | "error"; text: string }) => void;
}) {
  const caller = useCaller();
  const [keys, setKeys] = useState<ApiKeyInfo[] | null>(null);
  const [showForm, setShowForm] = useState(false);
  const [created, setCreated] = useState<CreatedApiKey | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const [nonce, setNonce] = useState(0);

  // Keys change rarely: load on open and after each change, no polling.
  useEffect(() => {
    const ctrl = new AbortController();
    api.keys(ctrl.signal).then(setKeys, () => {});
    return () => ctrl.abort();
  }, [nonce]);

  async function revoke(k: ApiKeyInfo) {
    if (!window.confirm(`Revoke key '${k.name}' (${k.role})? Anything using it gets 401 from its next request.`)) return;
    setBusy(k.id);
    try {
      await api.revokeKey(k.id);
      onChanged({ kind: "ok", text: `Revoked ${k.name}` });
    } catch (err) {
      onChanged({ kind: "error", text: (err as Error).message });
    } finally {
      setBusy(null);
      setNonce((n) => n + 1);
    }
  }

  return (
    <section className="card schedules keys">
      <div className="schedules-head">
        <h2>API keys</h2>
        <button className="btn btn-small" onClick={() => setShowForm((v) => !v)}>
          {showForm ? "Close" : "New"}
        </button>
      </div>

      {showForm && (
        <KeyForm
          onCreated={(k) => {
            setCreated(k);
            setShowForm(false);
            setNonce((n) => n + 1);
          }}
        />
      )}

      {created && (
        <div className="new-key">
          <span>
            New {created.role} key <strong>{created.name}</strong>. Copy it now: it won't be shown again.
          </span>
          <code className="mono" onClick={(e) => window.getSelection()?.selectAllChildren(e.currentTarget)}>
            {created.key}
          </code>
          <button className="btn btn-small" onClick={() => setCreated(null)}>
            Done
          </button>
        </div>
      )}

      {keys === null ? (
        <div className="empty small">Loading…</div>
      ) : (
        <ul className="schedule-list">
          {keys.map((k) => (
            <li key={k.id} className={k.revokedAt ? "is-paused" : ""}>
              <div className="schedule-main">
                <span className="schedule-name">
                  {k.name} <span className="kind" data-role={k.role}>{k.role}</span>
                  {k.id === caller?.keyId && <span className="muted"> (you)</span>}
                </span>
                <span className="schedule-meta mono">
                  {k.keyPrefix}… ·{" "}
                  {k.revokedAt
                    ? `revoked ${relative(k.revokedAt, now)}`
                    : k.lastUsedAt
                      ? `used ${relative(k.lastUsedAt, now)}`
                      : "never used"}
                </span>
              </div>
              {!k.revokedAt && k.id !== caller?.keyId && (
                <div className="schedule-actions">
                  <button className="btn btn-small btn-danger" disabled={busy === k.id} onClick={() => revoke(k)}>
                    Revoke
                  </button>
                </div>
              )}
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

function KeyForm({ onCreated }: { onCreated: (k: CreatedApiKey) => void }) {
  const [name, setName] = useState("");
  const [role, setRole] = useState<ApiRole>("viewer");
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  async function submit(e: FormEvent) {
    e.preventDefault();
    setSaving(true);
    setError(null);
    try {
      onCreated(await api.createKey(name.trim(), role));
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setSaving(false);
    }
  }

  return (
    <form className="schedule-form" onSubmit={submit}>
      <div className="row-fields two">
        <label>
          Name
          <input value={name} onChange={(e) => setName(e.target.value)} required maxLength={100} placeholder="e.g. grafana, alice" />
        </label>
        <label>
          Role
          <select value={role} onChange={(e) => setRole(e.target.value as ApiRole)}>
            {API_ROLES.map((r) => (
              <option key={r} value={r}>
                {r}
              </option>
            ))}
          </select>
        </label>
      </div>
      <span className="hint">viewer: read only · operator: + enqueue, cancel, retry, replay, pause · admin: + edit job types and schedules, manage keys</span>
      {error && <div className="field-error">{error}</div>}
      <button className="btn btn-primary" type="submit" disabled={saving || !name.trim()}>
        {saving ? "Creating…" : "Create key"}
      </button>
    </form>
  );
}
