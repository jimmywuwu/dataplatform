import { useState } from "react";
import { api } from "../api";
import { EngineIcon, ErrorBox, StateBadge, STATE_LABEL, ago, duration, usePoll, useToast } from "../ui";
import { InstanceDrawer } from "./InstanceDrawer";

/** All instances across jobs. */
export default function Runs() {
  const [engine, setEngine] = useState("");
  const [state, setState] = useState("");
  const [q, setQ] = useState("");
  const [sel, setSel] = useState<string>();
  const { toast, show } = useToast();
  const inst = usePoll(() => api.instances({ engine, state }), [engine, state]);
  const rows = (inst.data ?? []).filter((i) => !q || (i.jobName + i.id).includes(q));
  return (
    <>
      <div className="crumb">任務與流程 <span>›</span> <b>執行紀錄</b></div>
      <div className="head"><h1>執行紀錄</h1></div>
      <ErrorBox error={inst.error} />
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
                  <td className="mono">{i.id}</td><td className="withicon"><EngineIcon engine={i.engine} />{i.jobName}</td>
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
      {sel && <InstanceDrawer id={sel} onClose={() => setSel(undefined)} onChanged={() => inst.reload()} show={show} />}
      {toast}
    </>
  );
}
