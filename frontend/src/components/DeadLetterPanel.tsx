import { useState } from "react";
import { api } from "../api";
import { useCan } from "../auth";
import type { QueueMetrics } from "../types";

const REPLAY_LIMIT = 100;

// Dead letters grouped by job type, with bulk replay. Replay resets the
// attempt budget and runs the jobs now. Effects already recorded in the
// ledger are NOT re-applied (same job ids), so replaying after fixing a
// bug only redoes the work that never happened.
export function DeadLetterPanel({
  byType,
  onChanged,
}: {
  byType: QueueMetrics["deadLetterByType"] | null;
  onChanged: (msg: { kind: "ok" | "error"; text: string }) => void;
}) {
  const [busy, setBusy] = useState<string | null>(null);
  const can = useCan();
  if (!byType) return null;
  const total = byType.reduce((n, t) => n + t.count, 0);

  async function replay(jobType: string | undefined, count: number) {
    const what = jobType ? `'${jobType}'` : "all types";
    const n = Math.min(count, REPLAY_LIMIT);
    if (!window.confirm(`Replay ${n} dead-lettered job${n === 1 ? "" : "s"} (${what})? They get a fresh retry budget and run now.`)) return;
    setBusy(jobType ?? "*");
    try {
      const res = await api.replayDeadLetters({ jobType, limit: REPLAY_LIMIT });
      onChanged({ kind: "ok", text: `Replayed ${res.replayed} job${res.replayed === 1 ? "" : "s"} (${what})` });
    } catch (err) {
      onChanged({ kind: "error", text: (err as Error).message });
    } finally {
      setBusy(null);
    }
  }

  return (
    <section className="card dlq">
      <div className="schedules-head">
        <h2>Dead letters</h2>
        {total > 0 && can("operator") && (
          <button className="btn btn-small" disabled={busy !== null} onClick={() => replay(undefined, total)}>
            Replay all
          </button>
        )}
      </div>
      {byType.length === 0 ? (
        <div className="empty small">None. Jobs land here after a terminal error or their last attempt.</div>
      ) : (
        <ul className="dlq-list">
          {byType.map((t) => (
            <li key={t.jobType}>
              <span className="dlq-type">{t.jobType}</span>
              <span className="dlq-count">{t.count}</span>
              {can("operator") && (
                <button className="btn btn-small" disabled={busy !== null} onClick={() => replay(t.jobType, t.count)}>
                  Replay
                </button>
              )}
            </li>
          ))}
        </ul>
      )}
      {total > REPLAY_LIMIT && <span className="hint small-hint">Replays up to {REPLAY_LIMIT} per click, oldest first.</span>}
    </section>
  );
}
