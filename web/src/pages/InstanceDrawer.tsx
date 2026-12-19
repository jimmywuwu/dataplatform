import { useState } from "react";
import { api, type Instance } from "../api";
import { ErrorBox, StateBadge, ago, duration, usePoll } from "../ui";

export function InstanceDrawer({ id, onClose, onChanged, show }: { id: string; onClose: () => void; onChanged: () => void; show: (m: string) => void }) {
  const [t, setT] = useState<"overview" | "events" | "logs">("overview");
  const d = usePoll(() => api.instance(id), [id], 3000);
  const i: Instance | undefined = d.data?.instance;
  const act = async (a: "stop" | "restart" | "savepoint") => {
    try { await api.act(id, a); show("操作已送出"); d.reload(); onChanged(); }
    catch (e) { show((e as Error).message); }
  };
  const live = i && (i.state === "RUNNING" || i.state === "QUEUED" || i.state === "SUBMITTED");
  const done = i && ["FAILED", "KILLED", "SUCCEEDED", "SUSPENDED"].includes(i.state);
  return (
    <>
      <div className="scrim" onClick={onClose} />
      <aside className="drawer" role="dialog" aria-label="實例詳情">
        <div className="dhead">
          <div className="dtitle"><div><h2>{i?.jobName ?? id}</h2><span className="mono dim">{id}</span></div><button className="x" onClick={onClose} aria-label="關閉">×</button></div>
          {i && <div className="row"><StateBadge state={i.state} /><span className={`tag ${i.engine}`}>{i.engine}</span><span className="tag">v{i.version}</span></div>}
          {i && (
            <div className="acts">
              <button className="btn danger" disabled={!live} onClick={() => act("stop")}>停止</button>
              <button className="btn" disabled={!done} onClick={() => act("restart")}>重新執行</button>
              {i.k8sRef && <a className={`btn ${i.state === "RUNNING" ? "" : "disabled"}`} href={i.state === "RUNNING" ? `/api/v1/instances/${id}/ui/` : undefined} target="_blank" rel="noreferrer" aria-disabled={i.state !== "RUNNING"} title={i.state === "RUNNING" ? "" : "只有執行中才能開啟"}>開啟 {i.engine === "flink" ? "Flink Dashboard" : "Spark UI"} ↗</a>}
              {i.engine === "flink" && <button className="btn" disabled={i.state !== "RUNNING"} onClick={() => act("savepoint")}>觸發 Savepoint</button>}
            </div>
          )}
        </div>
        <div className="tabs" role="tablist">
          <button role="tab" aria-selected={t === "overview"} onClick={() => setT("overview")}>總覽</button>
          <button role="tab" aria-selected={t === "events"} onClick={() => setT("events")}>事件</button>
          <button role="tab" aria-selected={t === "logs"} onClick={() => setT("logs")}>日誌</button>
        </div>
        <div className="dbody">
          <ErrorBox error={d.error} />
          {i && t === "overview" && (
            <>
              <dl>
                <dt>引擎 / 模式</dt><dd>{i.engine} · {i.mode === "batch" ? "批次" : "串流(長駐)"}</dd>
                <dt>佇列</dt><dd>{i.queue}</dd><dt>觸發來源</dt><dd>{i.trigger}</dd>
                <dt>起始</dt><dd>{ago(i.startedAt)}</dd><dt>耗時</dt><dd className="mono">{duration(i.startedAt, i.endedAt)}</dd>
                <dt>嘗試次數</dt><dd>{i.attempt}</dd><dt>資源</dt><dd className="mono">{i.cpu} core · {i.memGiB} GiB</dd>
                <dt>K8s 資源</dt><dd className="mono">{i.k8sRef ?? "(範例資料,沒有實際工作負載)"}</dd>
                {i.savepoint && (<><dt>最近 savepoint</dt><dd className="mono">{i.savepoint}</dd></>)}
              </dl>
              {i.progress != null && (<div className="prog"><div className="between"><span>Stage 進度</span><span className="mono">{i.progress}%</span></div><div className="bar"><i style={{ width: `${i.progress}%` }} /></div></div>)}
              {i.message && <div className={`alert ${i.state === "FAILED" ? "bad" : ""}`}>{i.message}</div>}
            </>
          )}
          {t === "logs" && <LogsTab id={id} />}
          {d.data && t === "events" && (
            <ul className="ev">{d.data.events.map((e, n) => <li key={n}><time>{new Date(e.time).toLocaleTimeString("zh-TW", { hour12: false })}</time><span>{e.message}</span></li>)}</ul>
          )}
        </div>
      </aside>
    </>
  );
}


function LogsTab({ id }: { id: string }) {
  const [src, setSrc] = useState<"submit" | "app">("app");
  const l = usePoll(() => api.logs(id, src), [id, src], 3000);
  const data = l.data;
  return (
    <>
      <div className="seg" role="tablist" aria-label="日誌來源">
        <button role="tab" aria-selected={src === "submit"} onClick={() => setSrc("submit")}>提交 log</button>
        <button role="tab" aria-selected={src === "app"} onClick={() => setSrc("app")}>Application log</button>
      </div>
      <p className="dim hint">{src === "submit" ? "提交階段:Operator 狀態、K8s 事件、下載 jar 的 init container。" : "Driver(Spark)或 JobManager(Flink)的輸出,最後 300 行。"}</p>
      {l.error ? <ErrorBox error={l.error} /> : !data ? <div className="empty">載入中…</div>
        : !data.logs ? <div className="dim">{data.note ?? "目前沒有日誌"}</div> : <pre className="log">{data.logs}</pre>}
    </>
  );
}
