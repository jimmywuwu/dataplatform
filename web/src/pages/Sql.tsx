import { useState } from "react";
import { api, type QueryResult } from "../api";

const DEFAULT = "SELECT order_date, count(*) AS orders, round(sum(amount), 2) AS revenue\nFROM iceberg.warehouse.orders_daily\nGROUP BY order_date\nORDER BY order_date DESC\nLIMIT 7";

export default function Sql() {
  const [sql, setSql] = useState(DEFAULT);
  const [res, setRes] = useState<QueryResult>();
  const [err, setErr] = useState<string>();
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setErr(undefined);
    try { setRes(await api.query(sql)); } catch (e) { setErr((e as Error).message); }
    setBusy(false);
  };
  return (
    <>
      <div className="crumb">SQL <span>›</span> <b>查詢編輯器</b></div>
      <div className="head"><h1>SQL Editor</h1></div>
      <section className="panel">
        <textarea className="editor" id="sql" value={sql} spellCheck={false} onChange={(e) => setSql(e.target.value)} aria-label="SQL" />
        <div className="meta">
          <button className="btn primary" onClick={run} disabled={busy}>{busy ? "執行中…" : "執行"}</button>
          <span>引擎 Trino · iceberg.warehouse</span>
          {res && <span className="mono">{res.rows.length} 列 · {res.elapsedMs} ms</span>}
        </div>
        {res?.engine === "stub" && <div className="alert">Trino 尚未接上,目前回傳的是後端的固定範例結果。</div>}
        {err && <div className="alert bad">{err}</div>}
        {res && (
          <div className="tablewrap"><table style={{ minWidth: 420 }}>
            <thead><tr>{res.columns.map((c) => <th key={c}>{c}</th>)}</tr></thead>
            <tbody>{res.rows.map((r, n) => <tr key={n}>{r.map((v, k) => <td key={k} className="mono" style={{ textAlign: k ? "right" : "left" }}>{v}</td>)}</tr>)}</tbody>
          </table></div>
        )}
      </section>
    </>
  );
}
