import { useEffect, useState } from "react";
import { api } from "../api";
import { STATUS_LABEL, clockTime, duration } from "../format";
import type { JobEvent, JobEventKind } from "../types";

const EVENT_LABEL: Record<JobEventKind, string> = {
  enqueued: "Enqueued",
  claimed: "Claimed",
  succeeded: "Succeeded",
  retry_scheduled: "Failed, retry scheduled",
  dead_lettered: "Dead-lettered",
  lease_expired: "Lease expired",
  cancelled: "Cancelled",
  replayed: "Replayed",
  backfilled: "Existing before history",
  status_changed: "Status changed",
};

// The job's transition history. Refetched whenever the row's
// updatedAt changes (i.e. something happened), not on every poll.
export function JobHistory({ jobId, version }: { jobId: string; version: string }) {
  const [events, setEvents] = useState<JobEvent[] | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const ctrl = new AbortController();
    api
      .jobEvents(jobId, ctrl.signal)
      .then((e) => {
        setEvents(e);
        setError(null);
      })
      .catch((err) => {
        if ((err as Error).name !== "AbortError") setError((err as Error).message);
      });
    return () => ctrl.abort();
  }, [jobId, version]);

  if (error) return <div className="field-error">History unavailable: {error}</div>;
  if (!events) return <div className="muted small-hint">Loading history…</div>;

  return (
    <ol className="timeline">
      {events.map((e) => (
        <li key={e.id} data-status={e.toStatus}>
          <span className="dot" />
          <div className="timeline-body">
            <div className="timeline-head">
              <span className="timeline-event">{EVENT_LABEL[e.event] ?? e.event}</span>
              <span className="muted">→ {STATUS_LABEL[e.toStatus]}</span>
              <span className="muted mono timeline-time" title={e.at}>
                {clockTime(e.at)}
              </span>
            </div>
            <div className="timeline-meta muted">
              {e.attempt > 0 && <span>attempt {e.attempt}</span>}
              {e.workerId && <span className="mono">{e.workerId}</span>}
              {e.durationMs !== null && <span>ran {duration(e.durationMs)}</span>}
            </div>
            {e.error && <div className="error-text timeline-error">{e.error}</div>}
          </div>
        </li>
      ))}
    </ol>
  );
}
