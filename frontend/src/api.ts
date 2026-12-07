import type {
  Job,
  JobEvent,
  JobPage,
  JobStats,
  JobStatus,
  JobType,
  JobTypeCatalog,
  JobTypeInput,
  NewJobInput,
  QueueMetrics,
  Schedule,
  ScheduleInput,
} from "./types";

const BASE = (import.meta.env.VITE_API_URL as string | undefined) ?? "http://localhost:3001";

// Error carrying the API's own message (e.g. "cannot cancel a job in
// status 'claimed'"), so the UI can show the real reason for a 409.
export class ApiError extends Error {
  constructor(
    public status: number,
    message: string
  ) {
    super(message);
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  let res: Response;
  try {
    res = await fetch(`${BASE}${path}`, {
      ...init,
      headers: init?.body ? { "content-type": "application/json" } : undefined,
    });
  } catch (err) {
    if ((err as Error).name === "AbortError") throw err;
    throw new ApiError(0, `API unreachable at ${BASE}`);
  }
  const body = await res.json().catch(() => null);
  if (!res.ok) throw new ApiError(res.status, body?.error ?? `HTTP ${res.status}`);
  return body as T;
}

export const api = {
  stats: (signal?: AbortSignal) => request<JobStats>("/api/stats", { signal }),

  listJobs: (q: { status?: JobStatus; limit: number; offset: number }, signal?: AbortSignal) => {
    const params = new URLSearchParams({ limit: String(q.limit), offset: String(q.offset) });
    if (q.status) params.set("status", q.status);
    return request<JobPage>(`/api/jobs?${params}`, { signal });
  },

  enqueue: (job: NewJobInput) =>
    request<Job>("/api/jobs", { method: "POST", body: JSON.stringify(job) }),

  cancel: (id: string) => request<Job>(`/api/jobs/${id}/cancel`, { method: "POST" }),

  retry: (id: string) => request<Job>(`/api/jobs/${id}/retry`, { method: "POST" }),

  schedules: (signal?: AbortSignal) => request<Schedule[]>("/api/schedules", { signal }),

  putSchedule: (name: string, input: ScheduleInput) =>
    request<Schedule>(`/api/schedules/${encodeURIComponent(name)}`, { method: "PUT", body: JSON.stringify(input) }),

  setScheduleEnabled: (name: string, enabled: boolean) =>
    request<Schedule>(`/api/schedules/${encodeURIComponent(name)}`, {
      method: "PATCH",
      body: JSON.stringify({ enabled }),
    }),

  deleteSchedule: (name: string) =>
    request<null>(`/api/schedules/${encodeURIComponent(name)}`, { method: "DELETE" }),

  jobEvents: (id: string, signal?: AbortSignal) => request<JobEvent[]>(`/api/jobs/${id}/events`, { signal }),

  metrics: (windowSeconds: number, signal?: AbortSignal) =>
    request<QueueMetrics>(`/api/metrics?window=${windowSeconds}`, { signal }),

  replayDeadLetters: (input: { jobType?: string; limit: number }) =>
    request<{ replayed: number; jobIds: string[] }>("/api/dead-letter/replay", {
      method: "POST",
      body: JSON.stringify(input),
    }),

  // ---- Phase 9 ----

  jobTypes: (signal?: AbortSignal) => request<JobType[]>("/api/job-types", { signal }),

  jobTypeCatalog: (signal?: AbortSignal) => request<JobTypeCatalog>("/api/job-types-catalog", { signal }),

  putJobType: (name: string, input: JobTypeInput) =>
    request<JobType>(`/api/job-types/${encodeURIComponent(name)}`, { method: "PUT", body: JSON.stringify(input) }),

  setJobTypePaused: (name: string, paused: boolean) =>
    request<JobType>(`/api/job-types/${encodeURIComponent(name)}`, { method: "PATCH", body: JSON.stringify({ paused }) }),

  deleteJobType: (name: string) => request<null>(`/api/job-types/${encodeURIComponent(name)}`, { method: "DELETE" }),

  children: (id: string, signal?: AbortSignal) => request<JobPage>(`/api/jobs/${id}/children?limit=20`, { signal }),
};
