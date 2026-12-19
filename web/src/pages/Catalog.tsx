import { api } from "../api";
import { ErrorBox, ago, bytes, usePoll } from "../ui";

export default function Catalog() {
  const t = usePoll(() => api.tables(), [], 30000);
  return (
    <>
      <div className="crumb">資料 <span>›</span> <b>目錄</b></div>
      <div className="head"><h1>Catalog</h1></div>
      <p className="sub">Iceberg 表,catalog 使用 JDBC(PostgreSQL),資料存放在 S3 儲存的 warehouse。</p>
      <ErrorBox error={t.error} />
      <section className="panel"><div className="tablewrap"><table>
        <thead><tr><th>表</th><th>格式</th><th>列數</th><th>大小</th><th>更新</th></tr></thead>
        <tbody>{(t.data ?? []).map((x) => (
          <tr key={x.schema + x.name}>
            <td className="mono">iceberg.{x.schema}.{x.name}</td><td><span className="tag">{x.format}</span></td>
            <td className="mono">{x.rows.toLocaleString("en-US")}</td><td className="mono">{bytes(x.sizeBytes)}</td><td>{ago(x.updatedAt)}</td>
          </tr>))}
        </tbody></table></div></section>
    </>
  );
}
