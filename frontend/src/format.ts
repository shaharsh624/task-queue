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
