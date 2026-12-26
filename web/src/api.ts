// Types mirror internal/api/types.go. Keep in sync.
export type State = "QUEUED" | "SUBMITTED" | "RUNNING" | "UPGRADING" | "SUCCEEDED" | "FAILED" | "KILLED" | "SUSPENDED";

export interface Job { id: string; name: string; type: string; description: string; owner: string; folderId: string; latestVersion: number; createdAt: string; schedule?: string; timezone?: string; nextRunAt?: string }
export interface Folder { id: string; name: string; parentId: string; createdAt: string }
export interface SparkSpec { driverCores: number; driverMemory: string; executorInstances: number; executorCores: number; executorMemory: string }
export interface FlinkSpec { parallelism: number; taskSlots: number; jobManagerMemory: string; taskManagerMemory: string; upgradeMode: string }
export interface PythonSpec { cpu: number; memory: string; timeoutMinutes: number }
export type Engine = "spark" | "flink" | "python";
export interface JobConfig { engineVersion: string; artifactUri: string; mainClass: string; args: string[]; conf: Record<string, string>; spark?: SparkSpec; flink?: FlinkSpec; python?: PythonSpec; secrets?: string[] }
export interface JobVersion { version: number; config: JobConfig; comment: string; createdAt: string }
export interface JobDetail { job: Job; current: JobVersion | null; versions: JobVersion[] }
export interface EngineVersion { engine: Engine; version: string; image: string; patch: string }
export interface Instance {
  id: string; jobId: string; jobName: string; engine: Engine; mode: "batch" | "streaming"; state: State;
  version: number; queue: string; trigger: string; attempt: number; cpu: number; memGiB: number;
  progress?: number; message?: string; savepoint?: string; k8sRef?: string; startedAt: string; endedAt?: string;
}
export interface InstanceEvent { time: string; message: string }
export interface Queue { name: string; cpuQuota: number; cpuUsed: number; memQuotaGiB: number; memUsedGiB: number; pending: number }
export interface Table { schema: string; name: string; format: string; rows: number; sizeBytes: number; updatedAt: string }
export interface FileInfo { key: string; size: number; lastModified: string; uri: string }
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
  createJob: (j: { name: string; type: string; description: string; folderId: string }) => req<Job>("POST", "/jobs", j),
  job: (id: string) => req<JobDetail>("GET", `/jobs/${id}`),
  updateJob: (id: string, p: Partial<Pick<Job, "name" | "description" | "folderId" | "type" | "schedule" | "timezone">>) => req<Job>("PATCH", `/jobs/${id}`, p),
  deleteJob: (id: string) => req<void>("DELETE", `/jobs/${id}`),
  setConfig: (id: string, c: JobConfig, comment: string) => req<JobVersion>("PUT", `/jobs/${id}/config`, { ...c, comment }),
  engines: () => req<EngineVersion[]>("GET", "/engines"),
  folders: () => req<Folder[]>("GET", "/folders"),
  createFolder: (name: string, parentId: string) => req<Folder>("POST", "/folders", { name, parentId }),
  renameFolder: (id: string, name: string) => req<Folder>("PATCH", `/folders/${id}`, { name }),
  deleteFolder: (id: string) => req<void>("DELETE", `/folders/${id}`),
  runJob: (id: string) => req<Instance>("POST", `/jobs/${id}/instances`, { trigger: "manual" }),
  instances: (q: { engine?: string; state?: string; jobId?: string } = {}) => {
    const p = new URLSearchParams(Object.entries(q).filter(([, v]) => v) as [string, string][]).toString();
    return req<Instance[]>("GET", "/instances" + (p ? "?" + p : ""));
  },
  instance: (id: string) => req<{ instance: Instance; events: InstanceEvent[] }>("GET", `/instances/${id}`),
  logs: (id: string, source: "submit" | "app") => req<{ logs: string; note?: string }>("GET", `/instances/${id}/logs?source=${source}`),
  act: (id: string, a: "stop" | "restart" | "savepoint") => req<Instance>("POST", `/instances/${id}/${a}`),
  queues: () => req<Queue[]>("GET", "/queues"),
  tables: () => req<Table[]>("GET", "/catalog/tables"),
  files: () => req<FileInfo[]>("GET", "/files"),
  deleteFile: async (key: string) => {
    const res = await fetch("/api/v1/files?key=" + encodeURIComponent(key), { method: "DELETE" });
    if (!res.ok) throw new Error(((await res.json().catch(() => ({}))) as { error?: string }).error ?? res.statusText);
  },
  downloadUrl: (key: string) => "/api/v1/files/content?key=" + encodeURIComponent(key),
  /** Upload one file with progress. Rejects with Error whose `status` is the HTTP code (409 = already exists). */
  uploadFile: (file: File, folder: string, overwrite: boolean, onProgress: (pct: number) => void) =>
    new Promise<FileInfo>((resolve, reject) => {
      const fd = new FormData();
      fd.append("folder", folder); // must precede the file part
      fd.append("file", file);
      const xhr = new XMLHttpRequest();
      xhr.open("POST", "/api/v1/files" + (overwrite ? "?overwrite=true" : ""));
      xhr.upload.onprogress = (e) => e.lengthComputable && onProgress(Math.round((e.loaded / e.total) * 100));
      xhr.onload = () => {
        let body: { error?: string } & Partial<FileInfo> = {};
        try { body = JSON.parse(xhr.responseText); } catch { /* ignore */ }
        if (xhr.status >= 200 && xhr.status < 300) resolve(body as FileInfo);
        else reject(Object.assign(new Error(body.error ?? `HTTP ${xhr.status}`), { status: xhr.status }));
      };
      xhr.onerror = () => reject(Object.assign(new Error("網路錯誤"), { status: 0 }));
      xhr.send(fd);
    }),
  query: (sql: string) => req<QueryResult>("POST", "/sql/query", { sql }),
};
