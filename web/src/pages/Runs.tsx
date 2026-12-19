import { useState } from "react";
import { api, type Instance, type Job } from "../api";
import { ErrorBox, StateBadge, STATE_LABEL, ago, duration, usePoll, useToast } from "../ui";

type Tab = "runs" | "jobs";

export default function Runs() {
  const [tab, setTab] = useState<Tab>("runs");
  const [engine, setEngine] = useState("");
  const [state, setState] = useState("");
  const [q, setQ] = useState("");
  const [sel, setSel] = useState<string>();
  const [creating, setCreating] = useState(false);
  const { toast, show } = useToast();
  const inst = usePoll(() => api.instances({ engine, state }), [engine, state]);
  const jobs = usePoll(() => api.jobs(), []);

  const rows = (inst.data ?? []).filter((i) => !q || (i.jobName + i.id).includes(q));
  const run = async (j: Job) => {
    try { const i = await api.runJob(j.id); show(`已提交 ${i.id}`); inst.reload(); setTab("runs"); }
    catch (e) { show((e as Error).message); }
  };

  return (
    <>
      <div className="crumb">任務與流程 <span>›</span> <b>{tab === "runs" ? "執行紀錄" : "任務定義"}</b></div>
      <div className="head">
        <h1>Jobs &amp; Pipelines</h1>
        <button className="btn primary" onClick={() => setCreating(true)}>建立任務</button>
      </div>
      <div className="tabs" role="tablist">
        <button role="tab" aria-selected={tab === "runs"} onClick={() => setTab("runs")}>執行紀錄</button>
        <button role="tab" aria-selected={tab === "jobs"} onClick={() => setTab("jobs")}>任務定義</button>
      </div>
      <ErrorBox error={inst.error ?? jobs.error} />

      {tab === "runs" ? (
        <section className="panel">
          <div className="tools">
            <input type="search" placeholder="搜尋任務名稱或實例 ID" value={q} onChange={(e) => setQ(e.target.value)} aria-label="搜尋" />
            <select value={engine} onChange={(e) => setEngine(e.target.value)} aria-label="引擎">
              <option value="">全部引擎</option><option value="spark">Spark</option><option value="flink">Flink</option>
            </select>
            <select value={state} onChange={(e) => setState(e.target.value)} aria-label="狀態">
              <option value="">全部狀態</option>
              {Object.entries(STATE_LABEL).map(([k, v]) => <option key={k} value={k}>{v}</option>)}
            </select>
          </div>
          <div className="tablewrap">
            <table>
              <thead><tr><th>實例</th><th>任務</th><th>引擎</th><th>狀態</th><th>版本</th><th>佇列</th><th>觸發</th><th>起始</th><th>耗時</th></tr></thead>
              <tbody>
                {rows.length === 0 && <tr><td colSpan={9} className="empty">沒有符合條件的實例</td></tr>}
                {rows.map((i) => (
                  <tr key={i.id} className={sel === i.id ? "sel" : ""} tabIndex={0} onClick={() => setSel(i.id)} onKeyDown={(e) => e.key === "Enter" && setSel(i.id)}>
                    <td className="mono">{i.id}</td><td>{i.jobName}</td>
                    <td><span className={`tag ${i.engine}`}>{i.engine} · {i.mode === "batch" ? "批次" : "串流"}</span></td>
                    <td><StateBadge state={i.state} /></td>
                    <td className="mono">v{i.version}</td><td>{i.queue}</td><td>{i.trigger}</td>
                    <td>{ago(i.startedAt)}</td><td className="mono">{duration(i.startedAt, i.endedAt)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      ) : (
        <section className="panel">
          <div className="tablewrap">
            <table>
              <thead><tr><th>名稱</th><th>類型</th><th>版本</th><th>擁有者</th><th>說明</th><th /></tr></thead>
              <tbody>
                {(jobs.data ?? []).map((j) => (
                  <tr key={j.id}>
                    <td>{j.name}</td>
                    <td><span className={`tag ${j.type.startsWith("flink") ? "flink" : ""}`}>{j.type}</span></td>
                    <td className="mono">v{j.latestVersion}</td><td>{j.owner}</td><td className="wrap">{j.description}</td>
                    <td><button className="btn" onClick={() => run(j)}>立即執行</button></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {sel && <Drawer id={sel} onClose={() => setSel(undefined)} onChanged={() => inst.reload()} show={show} />}
      {creating && <CreateJob onClose={() => setCreating(false)} onDone={() => { setCreating(false); jobs.reload(); show("任務已建立"); setTab("jobs"); }} />}
      {toast}
    </>
  );
}

function Drawer({ id, onClose, onChanged, show }: { id: string; onClose: () => void; onChanged: () => void; show: (m: string) => void }) {
  const [t, setT] = useState<"overview" | "events">("overview");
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
              {i.engine === "flink" && <button className="btn" disabled={i.state !== "RUNNING"} onClick={() => act("savepoint")}>觸發 Savepoint</button>}
            </div>
          )}
        </div>
        <div className="tabs" role="tablist">
          <button role="tab" aria-selected={t === "overview"} onClick={() => setT("overview")}>總覽</button>
          <button role="tab" aria-selected={t === "events"} onClick={() => setT("events")}>事件</button>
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
                {i.savepoint && (<><dt>最近 savepoint</dt><dd className="mono">{i.savepoint}</dd></>)}
              </dl>
              {i.progress != null && (<div className="prog"><div className="between"><span>Stage 進度</span><span className="mono">{i.progress}%</span></div><div className="bar"><i style={{ width: `${i.progress}%` }} /></div></div>)}
              {i.message && <div className={`alert ${i.state === "FAILED" ? "bad" : ""}`}>{i.message}</div>}
            </>
          )}
          {d.data && t === "events" && (
            <ul className="ev">{d.data.events.map((e, n) => <li key={n}><time>{new Date(e.time).toLocaleTimeString("zh-TW", { hour12: false })}</time><span>{e.message}</span></li>)}</ul>
          )}
        </div>
      </aside>
    </>
  );
}

function CreateJob({ onClose, onDone }: { onClose: () => void; onDone: () => void }) {
  const [name, setName] = useState("");
  const [type, setType] = useState("spark-batch");
  const [description, setDescription] = useState("");
  const [err, setErr] = useState<string>();
  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    try { await api.createJob({ name, type, description }); onDone(); } catch (x) { setErr((x as Error).message); }
  };
  return (
    <>
      <div className="scrim" onClick={onClose} />
      <form className="modal" onSubmit={submit} aria-label="建立任務">
        <h2>建立任務</h2>
        <label>名稱<input id="job-name" value={name} onChange={(e) => setName(e.target.value)} required autoFocus /></label>
        <label>類型
          <select id="job-type" value={type} onChange={(e) => setType(e.target.value)}>
            <option value="spark-batch">spark-batch</option><option value="flink-streaming">flink-streaming</option><option value="flink-batch">flink-batch</option>
          </select>
        </label>
        <label>說明<input id="job-desc" value={description} onChange={(e) => setDescription(e.target.value)} /></label>
        {err && <div className="alert bad">{err}</div>}
        <div className="acts end"><button type="button" className="btn" onClick={onClose}>取消</button><button className="btn primary">建立</button></div>
      </form>
    </>
  );
}
