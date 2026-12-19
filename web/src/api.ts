// Types mirror internal/api/types.go. Keep in sync.
export type State = "QUEUED" | "SUBMITTED" | "RUNNING" | "UPGRADING" | "SUCCEEDED" | "FAILED" | "KILLED" | "SUSPENDED";

export interface Job { id: string; name: string; type: string; description: string; owner: string; latestVersion: number; createdAt: string }
export interface Instance {
  id: string; jobId: string; jobName: string; engine: "spark" | "flink"; mode: "batch" | "streaming"; state: State;
  version: number; queue: string; trigger: string; attempt: number; cpu: number; memGiB: number;
  progress?: number; message?: string; savepoint?: string; startedAt: string; endedAt?: string;
}
export interface InstanceEvent { time: string; message: string }
export interface Queue { name: string; cpuQuota: number; cpuUsed: number; memQuotaGiB: number; memUsedGiB: number; pending: number }
export interface Table { schema: string; name: string; format: string; rows: number; sizeBytes: number; updatedAt: string }
export interface QueryResult { engine: string; columns: string[]; rows: string[][]; elapsedMs: number }

async function req<T>(method: string, path: string, body?: unknown): Promise<T> {
  const res = await fetch("/api/v1" + path, {
    method,
    headers: body ? { "Content-Type": "application/json" } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error((data as { error?: string }).error ?? res.statusText);
  return data as T;
}

export const api = {
  jobs: () => req<Job[]>("GET", "/jobs"),
  createJob: (j: { name: string; type: string; description: string }) => req<Job>("POST", "/jobs", j),
  runJob: (id: string) => req<Instance>("POST", `/jobs/${id}/instances`, { trigger: "manual" }),
  instances: (q: { engine?: string; state?: string } = {}) => {
    const p = new URLSearchParams(Object.entries(q).filter(([, v]) => v) as [string, string][]).toString();
    return req<Instance[]>("GET", "/instances" + (p ? "?" + p : ""));
  },
  instance: (id: string) => req<{ instance: Instance; events: InstanceEvent[] }>("GET", `/instances/${id}`),
  act: (id: string, a: "stop" | "restart" | "savepoint") => req<Instance>("POST", `/instances/${id}/${a}`),
  queues: () => req<Queue[]>("GET", "/queues"),
  tables: () => req<Table[]>("GET", "/catalog/tables"),
  query: (sql: string) => req<QueryResult>("POST", "/sql/query", { sql }),
};
