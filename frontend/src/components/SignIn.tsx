import { useState, type FormEvent } from "react";
import { api, ApiError, auth } from "../api";
import type { Caller } from "../types";

// Shown when there's no key, or the API rejected the stored one.
export function SignIn({ reason, onSignedIn }: { reason: string | null; onSignedIn: (caller: Caller) => void }) {
  const [key, setKey] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  async function submit(e: FormEvent) {
    e.preventDefault();
    setBusy(true);
    setError(null);
    auth.setKey(key);
    try {
      onSignedIn(await api.whoami());
    } catch (err) {
      auth.clearKey();
      setError(err instanceof ApiError && err.status === 401 ? "That key isn't valid (or was revoked)." : (err as Error).message);
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="signin-wrap">
      <form className="card signin" onSubmit={submit}>
        <h1>Task Queue</h1>
        <p className="muted">Sign in with an API key.</p>
        {reason && <div className="banner banner-error">{reason}</div>}
        <label>
          API key
          <input
            type="password"
            autoComplete="off"
            spellCheck={false}
            placeholder="tq_…"
            value={key}
            onChange={(e) => setKey(e.target.value)}
            autoFocus
          />
        </label>
        {error && <div className="form-error">{error}</div>}
        <button className="btn btn-primary" type="submit" disabled={busy || !key.trim()}>
          {busy ? "Checking…" : "Sign in"}
        </button>
        <p className="muted small">
          No key yet? On the server: <code>npx ts-node src/keys.ts create --name=me --role=admin</code>
        </p>
      </form>
    </div>
  );
}
