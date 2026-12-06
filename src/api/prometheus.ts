import { JOB_STATUSES, QueueMetrics } from "../job/types";

// Renders a QueueMetrics snapshot in the Prometheus text exposition
// format (version 0.0.4), so any Prometheus/Grafana/VictoriaMetrics
// setup can scrape GET /metrics with no client library on our side.
//
// Every number comes from the database at scrape time, not from
// in-process counters. So it doesn't matter which API replica is
// scraped, and nothing resets when a process restarts. The cost is a few
// queries per scrape, which is fine at a 15s scrape interval.

export function renderPrometheus(m: QueueMetrics): string {
  const out: string[] = [];
  const metric = (name: string, type: "gauge" | "counter", help: string, samples: [string, number][]) => {
    out.push(`# HELP ${name} ${help}`, `# TYPE ${name} ${type}`);
    for (const [labels, value] of samples) out.push(`${name}${labels} ${formatValue(value)}`);
  };

  metric(
    "taskqueue_jobs",
    "gauge",
    "Jobs currently in each status.",
    JOB_STATUSES.map((s) => [`{status="${s}"}`, m.jobsByStatus[s]])
  );

  // Counters must only go up: derived from the append-only history
  // table, they do (unless rows are deleted; there is no retention yet).
  metric(
    "taskqueue_job_events_total",
    "counter",
    "Job state transitions recorded, by kind.",
    Object.entries(m.eventsTotal)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([event, n]) => [`{event="${escapeLabel(event)}"}`, n ?? 0])
  );

  metric(
    "taskqueue_oldest_ready_job_age_seconds",
    "gauge",
    "Age of the oldest pending job whose run_at has passed (queue lag). 0 when none is waiting.",
    [["", m.oldestReadySeconds]]
  );

  const w = m.window;
  const win = `window="${w.seconds}s"`;
  metric(
    "taskqueue_job_run_seconds",
    "gauge",
    `Run time (claim to success) quantiles over the trailing window. Absent quantiles mean no successes in the window.`,
    (
      [
        ["0.5", w.runMs.p50],
        ["0.95", w.runMs.p95],
        ["0.99", w.runMs.p99],
      ] as const
    )
      .filter(([, v]) => v !== null)
      .map(([q, v]) => [`{quantile="${q}",${win}}`, (v as number) / 1000])
  );
  metric("taskqueue_window_events", "gauge", "Transitions of each kind within the trailing window.", [
    [`{event="succeeded",${win}}`, w.succeeded],
    [`{event="retry_scheduled",${win}}`, w.retried],
    [`{event="dead_lettered",${win}}`, w.deadLettered],
    [`{event="lease_expired",${win}}`, w.leaseExpired],
  ]);

  metric(
    "taskqueue_dead_letter_jobs",
    "gauge",
    "Dead-lettered jobs by type (top 20 types).",
    m.deadLetterByType.map(({ jobType, count }) => [`{job_type="${escapeLabel(jobType)}"}`, count])
  );

  return out.join("\n") + "\n";
}

function formatValue(v: number): string {
  if (Number.isNaN(v)) return "NaN";
  if (!Number.isFinite(v)) return v > 0 ? "+Inf" : "-Inf";
  return String(v);
}

// Label values are user-controlled (job types). Per the exposition
// format, backslash, double quote and newline must be escaped.
function escapeLabel(v: string): string {
  return v.replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/\n/g, "\\n");
}
