import { useEffect, useRef, useState } from "react";
import { api, ApiError, auth } from "./api";
import { CallerContext, useCan } from "./auth";
import { DeadLetterPanel } from "./components/DeadLetterPanel";
import { EnqueueForm } from "./components/EnqueueForm";
import { JobsTable } from "./components/JobsTable";
import { JobTypesPanel } from "./components/JobTypesPanel";
import { KeysPanel } from "./components/KeysPanel";
import { MetricsStrip } from "./components/MetricsStrip";
import { SchedulesPanel } from "./components/SchedulesPanel";
import { SignIn } from "./components/SignIn";
import { StatTiles } from "./components/StatTiles";
import type { Caller, JobStatus } from "./types";
import { usePolling } from "./usePolling";

const PAGE_SIZE = 50;
const POLL_MS = 2000;
const METRICS_WINDOW_S = 300;

// Phase 10: the dashboard needs an API key. App checks the stored key
// (whoami), shows the sign-in screen without one, and drops back to it
// whenever any request answers 401 (key revoked while you were looking).
// An unreachable API is not a sign-out: the key is kept and the check
// retried.
export function App() {
  const [caller, setCaller] = useState<Caller | null>(null);
  const [checking, setChecking] = useState(auth.hasKey());
  const [unreachable, setUnreachable] = useState<string | null>(null);
  const [reason, setReason] = useState<string | null>(null);
  // The 401 listener only signs out a signed-in session; a wrong key on
  // the sign-in form is that form's own error.
  const signedIn = useRef(false);
  signedIn.current = caller !== null;

  useEffect(() => {
    if (!auth.hasKey()) return;
    const ctrl = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const check = () =>
      api.whoami(ctrl.signal).then(
        (c) => {
          setCaller(c);
          setUnreachable(null);
          setChecking(false);
        },
        (err) => {
          if (ctrl.signal.aborted) return;
          if (err instanceof ApiError && err.status === 401) {
            auth.clearKey();
            setReason("Your saved key was rejected (revoked, or wrong). Sign in again.");
            setChecking(false);
            return;
          }
          setUnreachable((err as Error).message);
          timer = setTimeout(check, POLL_MS);
        }
      );
    void check();
    return () => {
      ctrl.abort();
      clearTimeout(timer);
    };
  }, []);

  useEffect(() => {
    const unsubscribe = auth.onUnauthorized(() => {
      if (!signedIn.current) return;
      auth.clearKey();
      setCaller(null);
      setReason("The API rejected your key (revoked, or wrong). Sign in again.");
    });
    return () => {
      unsubscribe();
    };
  }, []);

  if (checking) {
    return <div className="signin-wrap muted">{unreachable ? `${unreachable}. Retrying…` : "Checking your key…"}</div>;
  }
  if (!caller) {
    return (
      <SignIn
        reason={reason}
        onSignedIn={(c) => {
          setReason(null);
          setCaller(c);
        }}
      />
    );
  }
  return (
    <CallerContext.Provider value={caller}>
      <Dashboard
        caller={caller}
        onSignOut={() => {
          auth.clearKey();
          setCaller(null);
          setReason(null);
        }}
      />
    </CallerContext.Provider>
  );
}

function Dashboard({ caller, onSignOut }: { caller: Caller; onSignOut: () => void }) {
  const can = useCan();
  const [status, setStatus] = useState<JobStatus | undefined>(undefined);
  const [offset, setOffset] = useState(0);
  const [live, setLive] = useState(true);
  const [busyIds, setBusyIds] = useState<Set<string>>(new Set());
  const [notice, setNotice] = useState<{ kind: "ok" | "error"; text: string } | null>(null);
  const [enqueuePreset, setEnqueuePreset] = useState<{ jobType: string; nonce: number } | null>(null);

  // Stats and the job page are fetched together so the tile counts and
  // the table always come from the same poll tick.
  const { data, error, lastUpdated, refresh } = usePolling(
    async (signal) => {
      const [stats, page, schedules, metrics, jobTypes] = await Promise.all([
        api.stats(signal),
        api.listJobs({ status, limit: PAGE_SIZE, offset }, signal),
        api.schedules(signal),
        api.metrics(METRICS_WINDOW_S, signal),
        api.jobTypes(signal),
      ]);
      return { stats, page, schedules, metrics, jobTypes };
    },
    { intervalMs: POLL_MS, enabled: live, key: `${status ?? "all"}:${offset}` }
  );

  // Jobs move between statuses while you watch, so a filtered page can
  // empty out from under you. Step back rather than strand the user on
  // a blank page.
  useEffect(() => {
    if (data && data.page.jobs.length === 0 && offset > 0) {
      setOffset(Math.max(0, Math.floor((data.page.total - 1) / PAGE_SIZE) * PAGE_SIZE));
    }
  }, [data, offset]);

  useEffect(() => {
    if (!notice) return;
    const t = setTimeout(() => setNotice(null), 4000);
    return () => clearTimeout(t);
  }, [notice]);

  function selectStatus(s: JobStatus | undefined) {
    setStatus(s);
    setOffset(0);
  }

  async function runAction(id: string, action: (id: string) => Promise<unknown>, label: string) {
    setBusyIds((prev) => new Set(prev).add(id));
    try {
      await action(id);
      setNotice({ kind: "ok", text: `${label} ${id.slice(0, 8)}` });
    } catch (err) {
      // Usually a 409: e.g. a worker claimed the job between the last
      // poll and the click. The API's message says exactly that.
      setNotice({ kind: "error", text: (err as Error).message });
    } finally {
      setBusyIds((prev) => {
        const next = new Set(prev);
        next.delete(id);
        return next;
      });
      refresh();
    }
  }

  const page = data?.page;
  const now = lastUpdated?.getTime() ?? Date.now();

  return (
    <div className="app">
      <header className="header">
        <div>
          <h1>Task Queue</h1>
          <p className="subtitle">Postgres-backed · SKIP LOCKED claims · lease-based ownership</p>
        </div>
        <div className="live">
          <span className={`live-dot ${error ? "is-error" : live ? "is-live" : ""}`} />
          <span className="live-text">
            {error ? "Disconnected" : live ? "Live" : "Paused"}
            {lastUpdated && <span className="muted"> · {lastUpdated.toLocaleTimeString()}</span>}
          </span>
          <button className="btn btn-small" onClick={() => setLive((l) => !l)}>
            {live ? "Pause" : "Resume"}
          </button>
          <button className="btn btn-small" onClick={refresh}>
            Refresh
          </button>
          <span className="whoami" title={`API key '${caller.name}'`}>
            {caller.name} <span className="kind" data-role={caller.role}>{caller.role}</span>
          </span>
          <button className="btn btn-small" onClick={onSignOut}>
            Sign out
          </button>
        </div>
      </header>

      {error && <div className="banner banner-error">{error}. Retrying every {POLL_MS / 1000}s.</div>}

      <StatTiles stats={data?.stats ?? null} selected={status} onSelect={selectStatus} />
      <MetricsStrip metrics={data?.metrics ?? null} />

      <div className="layout">
        <section className="card jobs-card">
          <div className="jobs-head">
            <h2>Jobs</h2>
            {page && (
              <div className="pager">
                <span className="muted">
                  {page.total === 0
                    ? "0 jobs"
                    : `${page.offset + 1}–${page.offset + page.jobs.length} of ${page.total}`}
                </span>
                <button
                  className="btn btn-small"
                  disabled={offset === 0}
                  onClick={() => setOffset(Math.max(0, offset - PAGE_SIZE))}
                >
                  Prev
                </button>
                <button
                  className="btn btn-small"
                  disabled={offset + PAGE_SIZE >= page.total}
                  onClick={() => setOffset(offset + PAGE_SIZE)}
                >
                  Next
                </button>
              </div>
            )}
          </div>
          {page ? (
            <JobsTable
              jobs={page.jobs}
              now={now}
              busyIds={busyIds}
              onCancel={(id) => runAction(id, api.cancel, "Cancelled")}
              onRetry={(id) => runAction(id, api.retry, "Re-queued")}
            />
          ) : (
            <div className="empty">{error ? "Waiting for API…" : "Loading…"}</div>
          )}
        </section>

        <aside className="sidebar">
          {can("operator") && (
            <EnqueueForm
              types={data?.jobTypes ?? null}
              preset={enqueuePreset}
              onEnqueued={(text) => {
                setNotice({ kind: "ok", text });
                refresh();
              }}
            />
          )}
          <JobTypesPanel
            types={data?.jobTypes ?? null}
            onUse={(name) => setEnqueuePreset({ jobType: name, nonce: Date.now() })}
            onChanged={(msg) => {
              setNotice(msg);
              refresh();
            }}
          />
          <DeadLetterPanel
            byType={data?.metrics.deadLetterByType ?? null}
            onChanged={(msg) => {
              setNotice(msg);
              refresh();
            }}
          />
          <SchedulesPanel
            schedules={data?.schedules ?? null}
            now={now}
            onChanged={(msg) => {
              setNotice(msg);
              refresh();
            }}
          />
          {can("admin") && <KeysPanel now={now} onChanged={setNotice} />}
        </aside>
      </div>

      {/* Shared suggestions for every "job type" input (enqueue, schedules). */}
      <datalist id="job-type-options">
        {data?.jobTypes.map((t) => (
          <option key={t.name} value={t.name}>
            {t.kind}
            {t.description ? ` · ${t.description}` : ""}
          </option>
        ))}
      </datalist>

      {notice && (
        <div className={`toast toast-${notice.kind}`} role="status">
          {notice.text}
        </div>
      )}
    </div>
  );
}
