import { useEffect, useState } from "react";
import { api, type Instance } from "../api";
import { ErrorBox, StateBadge, ago, duration, usePoll } from "../ui";

type Tab = "runs" | "overview" | "events" | "submit" | "app";
const TABS: { id: Tab; label: string }[] = [
  { id: "runs", label: "執行紀錄" }, { id: "overview", label: "總覽" }, { id: "events", label: "事件" },
  { id: "submit", label: "提交 log" }, { id: "app", label: "Application log" },
];

/** Everything about a job's instances in one tabbed block: run list, overview, events, submit log, application log. */
export function InstancePanel({ jobName, inst, show }: { jobName: string; inst: { data?: Instance[]; error?: string; reload: () => void }; show: (m: string) => void }) {
  const [tab, setTab] = useState<Tab>("runs");
  const [sel, setSel] = useState<string>();
  const rows = inst.data ?? [];
  // follow the newest run until the user picks one
  const cur = sel && rows.some((r) => r.id === sel) ? sel : rows[0]?.id;
  useEffect(() => { setSel(undefined); }, [jobName]);
  const pick = (id: string, to?: Tab) => { setSel(id); if (to) setTab(to); };

  return (
    <section className="panel">
      <div className="sect">
        <h3>執行</h3>
        {rows.length > 0 && (
          <label className="inline">實例
            <select value={cur} onChange={(e) => setSel(e.target.value)} aria-label="選擇實例">
              {rows.map((r) => <option key={r.id} value={r.id}>{r.id} · {r.state} · v{r.version}</option>)}
            </select>
          </label>
        )}
      </div>
      <div className="tabs" role="tablist">
        {TABS.map((t) => <button key={t.id} role="tab" aria-selected={tab === t.id} onClick={() => setTab(t.id)}>{t.label}</button>)}
      </div>
      <div className="pbody">
        <ErrorBox error={inst.error} />
        {tab === "runs" && (
          <div className="tablewrap"><table>
            <thead><tr><th>實例</th><th>狀態</th><th>版本</th><th>觸發</th><th>起始</th><th>耗時</th><th>資源</th></tr></thead>
            <tbody>
              {rows.length === 0 && <tr><td colSpan={7} className="empty">還沒有執行過。儲存參數後按「立即執行」。</td></tr>}
              {rows.map((i) => (
                <tr key={i.id} className={cur === i.id ? "sel" : ""} tabIndex={0} onClick={() => pick(i.id)} onDoubleClick={() => pick(i.id, "overview")} onKeyDown={(e) => e.key === "Enter" && pick(i.id, "overview")}>
                  <td className="mono">{i.id}</td><td><StateBadge state={i.state} /></td><td className="mono">v{i.version}</td>
                  <td>{i.trigger}</td><td>{ago(i.startedAt)}</td><td className="mono">{duration(i.startedAt, i.endedAt)}</td>
                  <td className="mono">{i.cpu ? `${i.cpu} core · ${i.memGiB} GiB` : "-"}</td>
                </tr>
              ))}
            </tbody></table>
            {rows.length > 0 && <p className="dim hint">點一列選擇實例(雙擊直接看總覽);其他分頁顯示被選中的實例。</p>}
          </div>
        )}
        {tab !== "runs" && !cur && <div className="empty">還沒有實例。</div>}
        {tab !== "runs" && cur && <Detail key={cur + tab} id={cur} tab={tab} onChanged={inst.reload} show={show} />}
      </div>
    </section>
  );
}

function Detail({ id, tab, onChanged, show }: { id: string; tab: Exclude<Tab, "runs">; onChanged: () => void; show: (m: string) => void }) {
  const d = usePoll(() => api.instance(id), [id], 3000);
  const i: Instance | undefined = d.data?.instance;
  const act = async (a: "stop" | "restart" | "savepoint") => {
    try { await api.act(id, a); show("操作已送出"); d.reload(); onChanged(); }
    catch (e) { show((e as Error).message); }
  };
  const live = i && (i.state === "RUNNING" || i.state === "QUEUED" || i.state === "SUBMITTED");
  const done = i && ["FAILED", "KILLED", "SUCCEEDED", "SUSPENDED"].includes(i.state);
  const uiOk = i?.state === "RUNNING";
  return (
    <>
      {i && (
        <div className="idhead">
          <span className="mono">{id}</span><StateBadge state={i.state} /><span className={`tag ${i.engine}`}>{i.engine}</span><span className="tag">v{i.version}</span>
          <span className="grow" />
          <button className="btn danger sm" disabled={!live} onClick={() => act("stop")}>停止</button>
          <button className="btn sm" disabled={!done} onClick={() => act("restart")}>重新執行</button>
          {i.engine === "flink" && <button className="btn sm" disabled={i.state !== "RUNNING"} onClick={() => act("savepoint")}>觸發 Savepoint</button>}
          {i.k8sRef && i.engine !== "python" && <a className={`btn sm ${uiOk ? "" : "disabled"}`} href={uiOk ? `/api/v1/instances/${id}/ui/` : undefined} target="_blank" rel="noreferrer" aria-disabled={!uiOk} title={uiOk ? "" : "只有執行中才能開啟"}>開啟 {i.engine === "flink" ? "Flink Dashboard" : "Spark UI"} ↗</a>}
        </div>
      )}
      <ErrorBox error={d.error} />
      {i && tab === "overview" && (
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
      {d.data && tab === "events" && (
        <ul className="ev">{d.data.events.map((e, n) => <li key={n}><time>{new Date(e.time).toLocaleTimeString("zh-TW", { hour12: false })}</time><span>{e.message}</span></li>)}</ul>
      )}
      {(tab === "submit" || tab === "app") && <Log id={id} src={tab} />}
    </>
  );
}

function Log({ id, src }: { id: string; src: "submit" | "app" }) {
  const l = usePoll(() => api.logs(id, src), [id, src], 3000);
  return (
    <>
      <p className="dim hint">{src === "submit" ? "提交階段:Operator 狀態、K8s 事件、下載 jar 的 init container。" : "Driver(Spark)或 JobManager(Flink)的輸出,最後 300 行。"}</p>
      {l.error ? <ErrorBox error={l.error} /> : !l.data ? <div className="empty">載入中…</div>
        : !l.data.logs ? <div className="dim">{l.data.note ?? "目前沒有日誌"}</div> : <pre className="log">{l.data.logs}</pre>}
    </>
  );
}
