import type { JobStatus } from "./types";

export const STATUS_LABEL: Record<JobStatus, string> = {
  pending: "Pending",
  claimed: "Claimed",
  succeeded: "Succeeded",
  failed: "Failed",
  dead_letter: "Dead letter",
  cancelled: "Cancelled",
};

// "3s ago" / "in 12s". Future times matter here: a pending job with
// run_at in the future is sitting out a retry backoff.
export function relative(iso: string | null, now: number): string {
  if (!iso) return "—";
  const diff = Math.round((new Date(iso).getTime() - now) / 1000);
  const abs = Math.abs(diff);
  const unit =
    abs < 60 ? `${abs}s` : abs < 3600 ? `${Math.floor(abs / 60)}m` : abs < 86400 ? `${Math.floor(abs / 3600)}h` : `${Math.floor(abs / 86400)}d`;
  if (abs < 1) return "now";
  return diff > 0 ? `in ${unit}` : `${unit} ago`;
}

export function shortId(id: string): string {
  return id.slice(0, 8);
}

// 150 -> "150ms", 2300 -> "2.3s", 64000 -> "1m 4s".
export function duration(ms: number | null | undefined): string {
  if (ms === null || ms === undefined) return "—";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(ms < 10_000 ? 1 : 0)}s`;
  const m = Math.floor(ms / 60_000);
  if (m < 60) return `${m}m ${Math.round((ms % 60_000) / 1000)}s`;
  return `${Math.floor(m / 60)}h ${m % 60}m`;
}

export function clockTime(iso: string): string {
  const d = new Date(iso);
  return `${d.toLocaleTimeString([], { hour12: false })}.${String(d.getMilliseconds()).padStart(3, "0")}`;
}
