import { useEffect, useRef, useState } from "react";
import type { Engine, State } from "./api";
import sparkLogo from "./assets/spark.png";
import flinkLogo from "./assets/flink.png";

export const STATE_LABEL: Record<State, string> = {
  RUNNING: "執行中", QUEUED: "排隊中", SUBMITTED: "已提交", UPGRADING: "升級中",
  SUCCEEDED: "成功", FAILED: "失敗", KILLED: "已終止", SUSPENDED: "已暫停",
};

const ICON: Record<State, string> = {
  RUNNING: "M8 2a6 6 0 0 1 6 6",
  SUCCEEDED: "M5.3 8.2l1.9 1.9 3.5-3.7",
  FAILED: "M5.8 5.8l4.4 4.4M10.2 5.8l-4.4 4.4",
  QUEUED: "M8 4.8V8l2.2 1.4",
  SUBMITTED: "M8 4.8V8l2.2 1.4",
  UPGRADING: "M3 8a5 5 0 0 1 8.5-3.5L13 6M13 8a5 5 0 0 1-8.5 3.5L3 10",
  KILLED: "M5.6 5.6h4.8v4.8H5.6z",
  SUSPENDED: "M6.4 5.6v4.8M9.6 5.6v4.8",
};

export function StateBadge({ state }: { state: State }) {
  const ring = state !== "UPGRADING";
  return (
    <span className={`state s-${state}`}>
      <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" aria-hidden>
        {ring && <circle cx="8" cy="8" r="6" opacity={state === "RUNNING" ? 0.25 : 1} />}
        <path d={ICON[state]} />
      </svg>
      {STATE_LABEL[state]}
    </span>
  );
}

export function ago(iso?: string): string {
  if (!iso) return "-";
  const s = Math.max(0, (Date.now() - new Date(iso).getTime()) / 1000);
  if (s < 60) return "剛剛";
  if (s < 3600) return `${Math.floor(s / 60)} 分鐘前`;
  if (s < 86400) return `${Math.floor(s / 3600)} 小時前`;
  return `${Math.floor(s / 86400)} 天前`;
}

export function duration(start: string, end?: string): string {
  const s = Math.max(0, ((end ? new Date(end).getTime() : Date.now()) - new Date(start).getTime()) / 1000);
  const d = Math.floor(s / 86400), h = Math.floor((s % 86400) / 3600), m = Math.floor((s % 3600) / 60);
  if (d) return `${d}d ${h}h`;
  if (h) return `${h}h ${m}m`;
  return `${m}m ${Math.floor(s % 60)}s`;
}

export function bytes(n: number): string {
  const u = ["B", "KB", "MB", "GB", "TB"];
  let i = 0;
  while (n >= 1000 && i < u.length - 1) { n /= 1000; i++; }
  return `${n.toFixed(i ? 1 : 0)} ${u[i]}`;
}

/** Fetch on mount and then poll; returns data, error and a reload function. */
export function usePoll<T>(fn: () => Promise<T>, deps: unknown[], ms = 5000) {
  const [data, setData] = useState<T>();
  const [error, setError] = useState<string>();
  const fnRef = useRef(fn);
  fnRef.current = fn;
  const reload = () => fnRef.current().then((d) => { setData(d); setError(undefined); }).catch((e: Error) => setError(e.message));
  useEffect(() => {
    reload();
    const t = setInterval(reload, ms);
    return () => clearInterval(t);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps);
  return { data, error, reload };
}

export function useToast() {
  const [msg, setMsg] = useState<string>();
  useEffect(() => { if (!msg) return; const t = setTimeout(() => setMsg(undefined), 2400); return () => clearTimeout(t); }, [msg]);
  return { toast: msg ? <div className="toast" role="status">{msg}</div> : null, show: setMsg };
}

export function ErrorBox({ error }: { error?: string }) {
  if (!error) return null;
  return <div className="alert bad">無法連線到 Platform API:{error}。請確認後端已啟動(go run ./cmd/api)。</div>;
}

/** Official Apache Spark and Apache Flink marks (images from spark.apache.org / flink.apache.org). */
export function EngineIcon({ engine, size = 16 }: { engine: Engine; size?: number }) {
  if (engine === "python") return <span className="eicon epy" style={{ width: size, height: size, fontSize: size * 0.55 }} title="Python (DuckDB runtime)">py</span>;
  return <img className="eicon" src={engine === "spark" ? sparkLogo : flinkLogo} width={size} height={size} alt={engine === "spark" ? "Apache Spark" : "Apache Flink"} title={engine === "spark" ? "Apache Spark" : "Apache Flink"} />;
}
export const engineOfType = (t: string): Engine => (t.startsWith("flink") ? "flink" : t.startsWith("python") ? "python" : "spark");
