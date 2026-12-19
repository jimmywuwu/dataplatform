import { useRef, useState } from "react";
import { api, type FileInfo } from "../api";
import { ErrorBox, ago, bytes, usePoll, useToast } from "../ui";

interface Item { id: number; file: File; folder: string; pct: number; status: "uploading" | "exists" | "error" | "done"; error?: string }

const FOLDERS = ["jars", "pyspark", "sql"];
let seq = 0;

export default function Files() {
  const list = usePoll(() => api.files(), [], 10000);
  const [folder, setFolder] = useState("jars");
  const [items, setItems] = useState<Item[]>([]);
  const [drag, setDrag] = useState(false);
  const [confirm, setConfirm] = useState<string>();
  const [filter, setFilter] = useState("");
  const input = useRef<HTMLInputElement>(null);
  const { toast, show } = useToast();

  const patch = (id: number, p: Partial<Item>) => setItems((xs) => xs.map((x) => (x.id === id ? { ...x, ...p } : x)));
  const start = async (it: Item, overwrite: boolean) => {
    patch(it.id, { status: "uploading", pct: 0, error: undefined });
    try {
      await api.uploadFile(it.file, it.folder, overwrite, (pct) => patch(it.id, { pct }));
      patch(it.id, { status: "done", pct: 100 });
      list.reload();
    } catch (e) {
      const err = e as Error & { status?: number };
      patch(it.id, err.status === 409 ? { status: "exists" } : { status: "error", error: err.message });
    }
  };
  const add = (files: FileList | File[]) => {
    const next: Item[] = Array.from(files).map((file) => ({ id: ++seq, file, folder: folder.trim(), pct: 0, status: "uploading" as const }));
    setItems((xs) => [...next, ...xs]);
    next.forEach((it) => start(it, false));
  };
  const copy = async (uri: string) => {
    try { await navigator.clipboard.writeText(uri); show("已複製路徑"); } catch { show(uri); }
  };
  const remove = async (f: FileInfo) => {
    try { await api.deleteFile(f.key); setConfirm(undefined); show("已刪除"); list.reload(); } catch (e) { show((e as Error).message); }
  };

  const rows = (list.data ?? []).filter((f) => !filter || f.key.includes(filter));
  return (
    <>
      <div className="crumb">工作區 <span>›</span> <b>檔案</b></div>
      <div className="head"><h1>Files</h1></div>
      <p className="sub">上傳 jar、PySpark 或 SQL 檔案到 S3 儲存的 <span className="mono">spark-artifacts</span>,建立任務時直接引用路徑。</p>
      <ErrorBox error={list.error} />

      <section className="panel">
        <div className="tools">
          <label className="inline">目錄
            <input list="folders" value={folder} onChange={(e) => setFolder(e.target.value)} placeholder="例如 jars" aria-label="上傳目錄" />
            <datalist id="folders">{FOLDERS.map((f) => <option key={f} value={f} />)}</datalist>
          </label>
        </div>
        <div
          className={`drop ${drag ? "over" : ""}`}
          onDragOver={(e) => { e.preventDefault(); setDrag(true); }}
          onDragLeave={() => setDrag(false)}
          onDrop={(e) => { e.preventDefault(); setDrag(false); if (e.dataTransfer.files.length) add(e.dataTransfer.files); }}
        >
          <div>把檔案拖到這裡,或</div>
          <button className="btn primary" onClick={() => input.current?.click()}>選擇檔案</button>
          <input ref={input} type="file" multiple hidden onChange={(e) => { if (e.target.files?.length) add(e.target.files); e.target.value = ""; }} />
          <div className="dim">上傳到 <span className="mono">s3://spark-artifacts/{folder.trim() ? folder.trim().replace(/^\/+|\/+$/g, "") + "/" : ""}</span>,單檔上限 1 GiB</div>
        </div>
        {items.length > 0 && (
          <ul className="uploads">
            {items.map((it) => (
              <li key={it.id}>
                <span className="mono name">{it.file.name}</span>
                <span className="dim">{bytes(it.file.size)}</span>
                {it.status === "uploading" && <div className="bar grow"><i style={{ width: `${it.pct}%` }} /></div>}
                {it.status === "done" && <span className="s-SUCCEEDED">已上傳</span>}
                {it.status === "error" && <span className="s-FAILED">{it.error}</span>}
                {it.status === "exists" && (
                  <span className="row">
                    <span className="s-QUEUED">檔案已存在</span>
                    <button className="btn" onClick={() => start(it, true)}>覆蓋</button>
                    <button className="btn" onClick={() => setItems((xs) => xs.filter((x) => x.id !== it.id))}>取消</button>
                  </span>
                )}
              </li>
            ))}
          </ul>
        )}
      </section>

      <section className="panel">
        <div className="tools"><input type="search" placeholder="搜尋檔案" value={filter} onChange={(e) => setFilter(e.target.value)} aria-label="搜尋檔案" /></div>
        <div className="tablewrap">
          <table>
            <thead><tr><th>檔案</th><th>大小</th><th>更新</th><th>S3 路徑</th><th /></tr></thead>
            <tbody>
              {rows.length === 0 && <tr><td colSpan={5} className="empty">{list.data ? "還沒有檔案,上傳第一個吧" : "載入中…"}</td></tr>}
              {rows.map((f) => (
                <tr key={f.key}>
                  <td className="mono">{f.key}</td><td className="mono">{bytes(f.size)}</td><td>{ago(f.lastModified)}</td>
                  <td><button className="linkbtn mono" onClick={() => copy(f.uri)} title="複製">{f.uri}</button></td>
                  <td className="rowacts">
                    <a className="btn" href={api.downloadUrl(f.key)}>下載</a>
                    {confirm === f.key
                      ? <><button className="btn danger" onClick={() => remove(f)}>確認刪除</button><button className="btn" onClick={() => setConfirm(undefined)}>取消</button></>
                      : <button className="btn danger" onClick={() => setConfirm(f.key)}>刪除</button>}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
      {toast}
    </>
  );
}
