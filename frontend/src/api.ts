import type {
  ApiKeyInfo,
  ApiRole,
  Caller,
  CreatedApiKey,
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

// The API key (Phase 10). Kept in localStorage so a reload doesn't sign
// you out. The trade-off: script injected into this page could read it,
// which is why the dashboard renders no HTML from the API (React escapes
// everything) and the API sends nosniff and no-framing headers. A key
// can be revoked from the Keys panel or `src/keys.ts revoke`.
const KEY_STORAGE = "tq_api_key";
let apiKey: string | null = localStorage.getItem(KEY_STORAGE);
const unauthorizedListeners = new Set<() => void>();

export const auth = {
  hasKey: () => apiKey !== null,
  setKey(key: string) {
    apiKey = key.trim();
    localStorage.setItem(KEY_STORAGE, apiKey);
  },
  clearKey() {
    apiKey = null;
    localStorage.removeItem(KEY_STORAGE);
  },
  // Called when any request comes back 401 (key revoked, or wrong).
  onUnauthorized(fn: () => void) {
    unauthorizedListeners.add(fn);
    return () => unauthorizedListeners.delete(fn);
  },
};

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  let res: Response;
  try {
    const headers: Record<string, string> = {};
    if (init?.body) headers["content-type"] = "application/json";
    if (apiKey) headers.authorization = `Bearer ${apiKey}`;
    res = await fetch(`${BASE}${path}`, { ...init, headers });
  } catch (err) {
    if ((err as Error).name === "AbortError") throw err;
    throw new ApiError(0, `API unreachable at ${BASE || window.location.origin}`);
  }
  const body = await res.json().catch(() => null);
  if (res.status === 401) unauthorizedListeners.forEach((fn) => fn());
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

  // ---- Phase 10 ----

  whoami: (signal?: AbortSignal) => request<Caller>("/api/whoami", { signal }),

  keys: (signal?: AbortSignal) => request<ApiKeyInfo[]>("/api/keys", { signal }),

  createKey: (name: string, role: ApiRole) =>
    request<CreatedApiKey>("/api/keys", { method: "POST", body: JSON.stringify({ name, role }) }),

  revokeKey: (id: string) => request<ApiKeyInfo>(`/api/keys/${id}/revoke`, { method: "POST" }),
};
