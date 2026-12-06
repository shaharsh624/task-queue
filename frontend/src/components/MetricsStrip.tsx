import { duration } from "../format";
import type { QueueMetrics } from "../types";

// Queue health at a glance, over the API's trailing window. Everything
// here is derived server-side from the transition history, so it's the
// same number Prometheus would scrape from /metrics.
export function MetricsStrip({ metrics }: { metrics: QueueMetrics | null }) {
  if (!metrics) return null;
  const w = metrics.window;
  const perMin = w.succeeded / (w.seconds / 60);
  const lagSec = metrics.oldestReadySeconds;
  const tiles: { label: string; value: string; hint: string; warn?: boolean }[] = [
    {
      label: "Queue lag",
      value: lagSec === 0 ? "0s" : duration(lagSec * 1000),
      hint: "Age of the oldest job that is due but unclaimed. Grows when workers can't keep up (or none are running).",
      warn: lagSec > 30,
    },
    {
      label: "Throughput",
      value: `${perMin < 10 ? perMin.toFixed(1) : Math.round(perMin)}/min`,
      hint: `${w.succeeded} succeeded in the window`,
    },
    {
      label: "Run time p50 · p95",
      value: w.runMs.p50 === null ? "—" : `${duration(w.runMs.p50)} · ${duration(w.runMs.p95)}`,
      hint: "Claim to success, successful runs only",
    },
    { label: "Retries", value: String(w.retried), hint: "Handler failures requeued with backoff" },
    {
      label: "Lease expiries",
      value: String(w.leaseExpired),
      hint: "Runs whose worker went silent (crash, kill, freeze) and the reaper took back",
      warn: w.leaseExpired > 0,
    },
    {
      label: "Dead-lettered",
      value: String(w.deadLettered),
      hint: "Terminal errors, exhausted retries, or a lease expiring on the final attempt",
      warn: w.deadLettered > 0,
    },
  ];

  return (
    <section className="metrics" aria-label="Queue metrics">
      <div className="metrics-caption muted">Last {Math.round(w.seconds / 60)} min</div>
      <div className="metrics-tiles">
        {tiles.map((t) => (
          <div key={t.label} className={`metric ${t.warn ? "is-warn" : ""}`} title={t.hint}>
            <div className="metric-label">{t.label}</div>
            <div className="metric-value">{t.value}</div>
          </div>
        ))}
      </div>
    </section>
  );
}
