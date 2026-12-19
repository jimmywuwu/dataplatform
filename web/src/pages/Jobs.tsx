import { useEffect, useMemo, useState } from "react";
import { api, type EngineVersion, type Folder, type Job, type JobConfig, type JobDetail, type JobVersion } from "../api";
import { EngineIcon, ErrorBox, StateBadge, ago, duration, usePoll, useToast } from "../ui";
import { InstanceDrawer } from "./InstanceDrawer";

const TYPES = [
  { v: "spark-batch", label: "Spark 批次" },
  { v: "flink-streaming", label: "Flink 串流" },
  { v: "flink-batch", label: "Flink 批次" },
];
const engineOf = (t: string) => (t.startsWith("flink") ? "flink" : "spark");
const go = (id?: string) => { location.hash = id ? `#/jobs/${id}` : "#/jobs"; };

export default function Jobs({ param }: { param?: string }) {
  const folders = usePoll(() => api.folders(), []);
  const jobs = usePoll(() => api.jobs(), []);
  const [folder, setFolder] = useState("");
  const [open, setOpen] = useState<Set<string>>(new Set(["folder-0001", "folder-0002", "folder-0003"]));
  const [dlg, setDlg] = useState<"folder" | "job" | null>(null);
  const { toast, show } = useToast();
  const reload = () => { folders.reload(); jobs.reload(); };

  const kids = useMemo(() => {
    const byParent = new Map<string, Folder[]>();
    (folders.data ?? []).forEach((f) => byParent.set(f.parentId, [...(byParent.get(f.parentId) ?? []), f]));
    const jobsBy = new Map<string, Job[]>();
    (jobs.data ?? []).forEach((j) => jobsBy.set(j.folderId, [...(jobsBy.get(j.folderId) ?? []), j]));
    return { byParent, jobsBy };
  }, [folders.data, jobs.data]);

  const Node = ({ f, depth }: { f: Folder; depth: number }) => {
    const isOpen = open.has(f.id);
    return (
      <li>
        <div className={`tnode ${folder === f.id && !param ? "cur" : ""}`} style={{ paddingLeft: 8 + depth * 14 }}>
          <button className="caret" aria-label={isOpen ? "收合" : "展開"} onClick={() => setOpen((s) => { const n = new Set(s); isOpen ? n.delete(f.id) : n.add(f.id); return n; })}>{isOpen ? "▾" : "▸"}</button>
          <button className="tlabel" onClick={() => { setFolder(f.id); go(); }}>📁 {f.name}</button>
        </div>
        {isOpen && <Children parent={f.id} depth={depth + 1} />}
      </li>
    );
  };
  const Children = ({ parent, depth }: { parent: string; depth: number }) => (
    <ul className="tree">
      {(kids.byParent.get(parent) ?? []).map((f) => <Node key={f.id} f={f} depth={depth} />)}
      {(kids.jobsBy.get(parent) ?? []).map((j) => (
        <li key={j.id}><div className={`tnode ${param === j.id ? "cur" : ""}`} style={{ paddingLeft: 8 + depth * 14 + 18 }}>
          <button className="tlabel" onClick={() => go(j.id)}><EngineIcon engine={engineOf(j.type)} />{j.name}</button>
        </div></li>
      ))}
    </ul>
  );

  const curFolder = (folders.data ?? []).find((f) => f.id === folder);
  const parentName = curFolder ? curFolder.name : "根目錄";
  return (
    <>
      <div className="crumb">任務與流程 <span>›</span> <b>任務</b></div>
      <div className="head"><h1>任務</h1></div>
      <ErrorBox error={folders.error ?? jobs.error} />
      <div className={`split ${param ? "job" : ""}`}>
        <aside className="panel treebox" aria-label="任務目錄">
          <div className="treetools">
            <span className="dim" title={parentName}>新增到:{parentName}</span>
            <span className="row">
              <button className="btn sm" onClick={() => setDlg("folder")}>＋ 資料夾</button>
              <button className="btn sm primary" onClick={() => setDlg("job")}>＋ 任務</button>
            </span>
          </div>
          <div className={`tnode ${folder === "" && !param ? "cur" : ""}`}><button className="tlabel" onClick={() => { setFolder(""); go(); }}>🗂 根目錄</button></div>
          <Children parent="" depth={0} />
        </aside>
        {param
          ? <JobPage key={param} id={param} folders={folders.data ?? []} onChanged={reload} show={show} />
          : <div className="detail"><FolderView folder={curFolder} jobs={jobs.data ?? []} folders={folders.data ?? []} parent={folder} onChanged={() => { reload(); }} show={show} onPick={(id) => setFolder(id)} /></div>}
      </div>
      {dlg && <Create kind={dlg} parent={folder} parentName={parentName} onClose={() => setDlg(null)} onDone={(id) => { setDlg(null); reload(); if (folder) setOpen((s) => new Set(s).add(folder)); if (id) go(id); show(dlg === "job" ? "任務已建立,請設定參數" : "資料夾已建立"); }} />}
      {toast}
    </>
  );
}

function FolderView({ folder, jobs, folders, parent, onChanged, show, onPick }: { folder?: Folder; jobs: Job[]; folders: Folder[]; parent: string; onChanged: () => void; show: (m: string) => void; onPick: (id: string) => void }) {
  const [rename, setRename] = useState<string>();
  const [confirm, setConfirm] = useState(false);
  const subs = folders.filter((f) => f.parentId === parent);
  const here = jobs.filter((j) => j.folderId === parent);
  const doRename = async () => { try { await api.renameFolder(folder!.id, rename ?? ""); setRename(undefined); onChanged(); } catch (e) { show((e as Error).message); } };
  const doDelete = async () => { try { await api.deleteFolder(folder!.id); show("資料夾已刪除"); onPick(""); onChanged(); } catch (e) { show((e as Error).message); setConfirm(false); } };
  return (
    <section className="panel">
      <div className="tools between">
        <b>{folder ? folder.name : "根目錄"}</b>
        {folder && (
          <span className="row">
            {rename === undefined
              ? <button className="btn" onClick={() => setRename(folder.name)}>重新命名</button>
              : <><input value={rename} onChange={(e) => setRename(e.target.value)} aria-label="新名稱" /><button className="btn primary" onClick={doRename}>儲存</button><button className="btn" onClick={() => setRename(undefined)}>取消</button></>}
            {confirm ? <><button className="btn danger" onClick={doDelete}>確認刪除</button><button className="btn" onClick={() => setConfirm(false)}>取消</button></> : <button className="btn danger" onClick={() => setConfirm(true)}>刪除資料夾</button>}
          </span>
        )}
      </div>
      <div className="tablewrap"><table>
        <thead><tr><th>名稱</th><th>類型</th><th>版本</th><th>擁有者</th><th>說明</th></tr></thead>
        <tbody>
          {subs.length + here.length === 0 && <tr><td colSpan={5} className="empty">這裡還沒有內容。用右上角的按鈕新增資料夾或任務。</td></tr>}
          {subs.map((f) => <tr key={f.id} tabIndex={0} onClick={() => onPick(f.id)}><td>📁 {f.name}</td><td colSpan={4} className="dim">資料夾</td></tr>)}
          {here.map((j) => (
            <tr key={j.id} tabIndex={0} onClick={() => go(j.id)} onKeyDown={(e) => e.key === "Enter" && go(j.id)}>
              <td className="withicon"><EngineIcon engine={engineOf(j.type)} />{j.name}</td><td><span className={`tag ${engineOf(j.type)}`}>{j.type}</span></td>
              <td className="mono">{j.latestVersion ? `v${j.latestVersion}` : "未設定"}</td><td>{j.owner}</td><td className="wrap">{j.description}</td>
            </tr>
          ))}
        </tbody></table></div>
    </section>
  );
}

// ---------------- job page: settings + runs ----------------

interface Form {
  type: string; engineVersion: string; artifactUri: string; mainClass: string; args: string; conf: string; comment: string;
  dCores: number; dMem: string; eInst: number; eCores: number; eMem: string;
  par: number; slots: number; jm: string; tm: string; upgrade: string;
}
const DEFAULT: Form = { type: "spark-batch", engineVersion: "", artifactUri: "", mainClass: "", args: "", conf: "", comment: "",
  dCores: 1, dMem: "1g", eInst: 2, eCores: 1, eMem: "1g", par: 2, slots: 2, jm: "1g", tm: "1g", upgrade: "stateless" };

function toForm(type: string, c: JobConfig | undefined): Form {
  if (!c) return { ...DEFAULT, type };
  return { ...DEFAULT, type, engineVersion: c.engineVersion, artifactUri: c.artifactUri, mainClass: c.mainClass, args: c.args.join("\n"),
    conf: Object.entries(c.conf).map(([k, v]) => `${k}=${v}`).join("\n"),
    ...(c.spark ? { dCores: c.spark.driverCores, dMem: c.spark.driverMemory, eInst: c.spark.executorInstances, eCores: c.spark.executorCores, eMem: c.spark.executorMemory } : {}),
    ...(c.flink ? { par: c.flink.parallelism, slots: c.flink.taskSlots, jm: c.flink.jobManagerMemory, tm: c.flink.taskManagerMemory, upgrade: c.flink.upgradeMode } : {}) };
}
function toConfig(f: Form): JobConfig {
  const conf: Record<string, string> = {};
  f.conf.split("\n").map((l) => l.trim()).filter(Boolean).forEach((l) => {
    const i = l.indexOf("=");
    if (i < 1) throw new Error(`設定格式錯誤:「${l}」,請寫成 key=value`);
    conf[l.slice(0, i).trim()] = l.slice(i + 1).trim();
  });
  const base = { engineVersion: f.engineVersion, artifactUri: f.artifactUri.trim(), mainClass: f.mainClass.trim(), args: f.args.split("\n").map((l) => l.trim()).filter(Boolean), conf };
  return engineOf(f.type) === "spark"
    ? { ...base, spark: { driverCores: f.dCores, driverMemory: f.dMem, executorInstances: f.eInst, executorCores: f.eCores, executorMemory: f.eMem } }
    : { ...base, flink: { parallelism: f.par, taskSlots: f.slots, jobManagerMemory: f.jm, taskManagerMemory: f.tm, upgradeMode: f.upgrade } };
}

function JobPage({ id, folders, onChanged, show }: { id: string; folders: Folder[]; onChanged: () => void; show: (m: string) => void }) {
  const [d, setD] = useState<JobDetail>();
  const [f, setF] = useState<Form>(DEFAULT);
  const [dirty, setDirty] = useState(false);
  const [err, setErr] = useState<string>();
  const [engines, setEngines] = useState<EngineVersion[]>([]);
  const [files, setFiles] = useState<string[]>([]);
  const [sel, setSel] = useState<string>();
  const [confirmDel, setConfirmDel] = useState(false);
  const inst = usePoll(() => api.instances({ jobId: id }), [id], 3000);

  const load = async () => {
    try {
      const x = await api.job(id);
      setD(x); setF(toForm(x.job.type, x.current?.config)); setDirty(false); setErr(undefined);
    } catch (e) { setErr((e as Error).message); }
  };
  useEffect(() => { load(); api.engines().then(setEngines).catch(() => {}); api.files().then((l) => setFiles(l.map((x) => x.uri))).catch(() => {}); }, [id]);

  const set = <K extends keyof Form>(k: K, v: Form[K]) => { setF((x) => ({ ...x, [k]: v })); setDirty(true); };
  const eng = engineOf(f.type);
  const versions = engines.filter((e) => e.engine === eng);
  const changeType = (t: string) => {
    const e = engines.filter((x) => x.engine === engineOf(t));
    setF((x) => ({ ...x, type: t, engineVersion: engineOf(t) === eng ? x.engineVersion : e[0]?.version ?? "" })); setDirty(true);
  };

  const save = async () => {
    setErr(undefined);
    try {
      const cfg = toConfig(f);
      if (d && f.type !== d.job.type) await api.updateJob(id, { type: f.type });
      const v = await api.setConfig(id, cfg, f.comment);
      show(`已儲存為 v${v.version}`); await load(); onChanged(); inst.reload();
    } catch (e) { setErr((e as Error).message); }
  };
  const run = async () => {
    try { const i = await api.runJob(id); show(`已提交 ${i.id}`); inst.reload(); } catch (e) { show((e as Error).message); }
  };
  const remove = async () => {
    try { await api.deleteJob(id); show("任務已刪除"); onChanged(); go(); } catch (e) { show((e as Error).message); setConfirmDel(false); }
  };
  const move = async (folderId: string) => { try { await api.updateJob(id, { folderId }); show("已移動"); onChanged(); load(); } catch (e) { show((e as Error).message); } };

  if (!d) return <><ErrorBox error={err} /><div className="empty">載入中…</div></>;
  const j = d.job;
  const unsaved = !d.current;
  const draft = (() => { try { return toConfig(f); } catch { return null; } })();
  return (
    <>
    <div className="detail">
      <section className="panel">
        <div className="jobhead">
          <div>
            <h2 className="withicon"><EngineIcon engine={engineOf(j.type)} size={20} />{j.name}</h2>
            <div className="row"><span className={`tag ${engineOf(j.type)}`}>{j.type}</span><span className="dim mono">{j.id}</span>
              <span className="dim">{unsaved ? "尚未設定參數" : `目前版本 v${d.current!.version}`}</span></div>
          </div>
          <div className="acts">
            <select value={j.folderId} onChange={(e) => move(e.target.value)} aria-label="所在資料夾">
              <option value="">根目錄</option>{folders.map((x) => <option key={x.id} value={x.id}>{x.name}</option>)}
            </select>
            <button className="btn primary" onClick={run} disabled={unsaved || dirty} title={dirty ? "請先儲存設定" : ""}>立即執行</button>
            {confirmDel ? <><button className="btn danger" onClick={remove}>確認刪除</button><button className="btn" onClick={() => setConfirmDel(false)}>取消</button></> : <button className="btn danger" onClick={() => setConfirmDel(true)}>刪除任務</button>}
          </div>
        </div>
      </section>

      <section className="panel">
        <div className="sect"><h3>參數設定</h3>
        </div>
        <form className="form" onSubmit={(e) => { e.preventDefault(); save(); }}>
          <label>任務類型
            <select id="f-type" value={f.type} onChange={(e) => changeType(e.target.value)}>{TYPES.map((t) => <option key={t.v} value={t.v}>{t.label}({t.v})</option>)}</select>
            {d.job.type !== f.type && <small className="warn">切換引擎後必須重新儲存參數才能執行</small>}
          </label>
          <label>{eng === "spark" ? "Spark" : "Flink"} 版本
            <select id="f-engine" value={f.engineVersion} onChange={(e) => set("engineVersion", e.target.value)} required>
              <option value="" disabled>選擇版本</option>{versions.map((v) => <option key={v.version} value={v.version}>{v.version}({v.image})</option>)}
            </select>
          </label>
          <label className="wide">程式檔案(S3 路徑)
            <input id="f-artifact" list="artifacts" value={f.artifactUri} onChange={(e) => set("artifactUri", e.target.value)} placeholder="s3://spark-artifacts/jars/app.jar" required />
            <datalist id="artifacts">{files.map((u) => <option key={u} value={u} />)}</datalist>
            <small>到「檔案」頁上傳後,可在此選擇或貼上路徑。</small>
          </label>
          <label>主類別 {f.artifactUri.endsWith(".jar") ? "" : <span className="dim">(jar 才需要)</span>}
            <input id="f-main" value={f.mainClass} onChange={(e) => set("mainClass", e.target.value)} placeholder="com.example.Main" />
          </label>
          <label>啟動參數(每行一個)
            <textarea id="f-args" rows={3} value={f.args} onChange={(e) => set("args", e.target.value)} placeholder={"--date\n2026-12-19"} />
          </label>

          {eng === "spark" ? (
            <fieldset className="wide"><legend>Spark 資源</legend><div className="grid">
              <label>Driver 核心<input type="number" min={1} max={8} value={f.dCores} onChange={(e) => set("dCores", +e.target.value)} /></label>
              <label>Driver 記憶體<input value={f.dMem} onChange={(e) => set("dMem", e.target.value)} placeholder="1g" /></label>
              <label>Executor 數量<input type="number" min={1} max={20} value={f.eInst} onChange={(e) => set("eInst", +e.target.value)} /></label>
              <label>Executor 核心<input type="number" min={1} max={8} value={f.eCores} onChange={(e) => set("eCores", +e.target.value)} /></label>
              <label>Executor 記憶體<input value={f.eMem} onChange={(e) => set("eMem", e.target.value)} placeholder="2g" /></label>
            </div></fieldset>
          ) : (
            <fieldset className="wide"><legend>Flink 資源</legend><div className="grid">
              <label>Parallelism<input type="number" min={1} max={32} value={f.par} onChange={(e) => set("par", +e.target.value)} /></label>
              <label>Task slots<input type="number" min={1} max={16} value={f.slots} onChange={(e) => set("slots", +e.target.value)} /></label>
              <label>JobManager 記憶體<input value={f.jm} onChange={(e) => set("jm", e.target.value)} placeholder="1g" /></label>
              <label>TaskManager 記憶體<input value={f.tm} onChange={(e) => set("tm", e.target.value)} placeholder="2g" /></label>
              <label>升級模式
                <select value={f.upgrade} onChange={(e) => set("upgrade", e.target.value)}>
                  <option value="stateless">stateless(不保留狀態)</option><option value="last-state">last-state(從最近 checkpoint)</option><option value="savepoint">savepoint(從 savepoint)</option>
                </select>
              </label>
            </div></fieldset>
          )}
          <label className="wide">進階設定({eng === "spark" ? "Spark conf" : "Flink 設定"},每行 key=value)
            <textarea id="f-conf" rows={3} value={f.conf} onChange={(e) => set("conf", e.target.value)} placeholder={eng === "spark" ? "spark.sql.shuffle.partitions=64" : "execution.checkpointing.interval=60s"} />
            <small>kubernetes 相關與 spark.master 由平台管理,不可覆寫。</small>
          </label>
          <label className="wide">這次修改的說明(選填)<input value={f.comment} onChange={(e) => set("comment", e.target.value)} placeholder="例如:把 executor 調到 4" /></label>
          {err && <div className="alert bad wide">{err}</div>}
          <div className="acts wide end">
            {dirty && <span className="dim">有尚未儲存的修改</span>}
            <button type="button" className="btn" disabled={!dirty} onClick={load}>還原</button>
            <button className="btn primary" disabled={!dirty && !unsaved}>儲存為新版本</button>
          </div>
        </form>
      </section>

      <RunsBelow jobName={j.name} inst={inst} show={show} />
    </div>
    <VersionSide versions={d.versions} currentVersion={d.current?.version} draft={draft} dirty={dirty}
      onLoad={(v) => { setF({ ...toForm(f.type, v.config), type: f.type, comment: "" }); setDirty(true); show(`已載入 v${v.version} 的參數,尚未儲存`); }} />
    </>
  );
}

function RunsBelow({ jobName, inst, show }: { jobName: string; inst: ReturnType<typeof usePoll<import("../api").Instance[]>>; show: (m: string) => void }) {
  const [sel, setSel] = useState<string>();
  const rows = inst.data ?? [];
  return (
    <section className="panel">
      <div className="sect"><h3>執行紀錄</h3><span className="dim">{jobName} · 每 3 秒更新</span></div>
      <div className="tablewrap"><table>
        <thead><tr><th>實例</th><th>狀態</th><th>版本</th><th>觸發</th><th>起始</th><th>耗時</th><th>資源</th></tr></thead>
        <tbody>
          {rows.length === 0 && <tr><td colSpan={7} className="empty">還沒有執行過。儲存參數後按「立即執行」。</td></tr>}
          {rows.map((i) => (
            <tr key={i.id} className={sel === i.id ? "sel" : ""} tabIndex={0} onClick={() => setSel(i.id)} onKeyDown={(e) => e.key === "Enter" && setSel(i.id)}>
              <td className="mono">{i.id}</td><td><StateBadge state={i.state} /></td><td className="mono">v{i.version}</td>
              <td>{i.trigger}</td><td>{ago(i.startedAt)}</td><td className="mono">{duration(i.startedAt, i.endedAt)}</td>
              <td className="mono">{i.cpu ? `${i.cpu} core · ${i.memGiB} GiB` : "-"}</td>
            </tr>
          ))}
        </tbody></table></div>
      {sel && <InstanceDrawer id={sel} onClose={() => setSel(undefined)} onChanged={() => inst.reload()} show={show} />}
    </section>
  );
}

function Create({ kind, parent, parentName, onClose, onDone }: { kind: "folder" | "job"; parent: string; parentName: string; onClose: () => void; onDone: (jobId?: string) => void }) {
  const [name, setName] = useState("");
  const [type, setType] = useState("spark-batch");
  const [desc, setDesc] = useState("");
  const [err, setErr] = useState<string>();
  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      if (kind === "folder") { await api.createFolder(name, parent); onDone(); }
      else { const j = await api.createJob({ name, type, description: desc, folderId: parent }); onDone(j.id); }
    } catch (x) { setErr((x as Error).message); }
  };
  return (
    <>
      <div className="scrim" onClick={onClose} />
      <form className="modal" onSubmit={submit} aria-label={kind === "folder" ? "新增資料夾" : "新增任務"}>
        <h2>{kind === "folder" ? "新增資料夾" : "新增任務"}</h2>
        <div className="dim">位置:{parentName}</div>
        <label>名稱<input id="c-name" value={name} onChange={(e) => setName(e.target.value)} required autoFocus /></label>
        {kind === "job" && <>
          <label>任務類型<select id="c-type" value={type} onChange={(e) => setType(e.target.value)}>{TYPES.map((t) => <option key={t.v} value={t.v}>{t.label}({t.v})</option>)}</select></label>
          <label>說明<input id="c-desc" value={desc} onChange={(e) => setDesc(e.target.value)} /></label>
        </>}
        {err && <div className="alert bad">{err}</div>}
        <div className="acts end"><button type="button" className="btn" onClick={onClose}>取消</button><button className="btn primary">建立</button></div>
      </form>
    </>
  );
}

// ---------------- version side panel: pick, load and compare parameters ----------------

function flat(c: JobConfig): Record<string, string> {
  const o: Record<string, string> = { "引擎版本": c.engineVersion, "程式檔案": c.artifactUri, "主類別": c.mainClass || "-", "啟動參數": c.args.join(" ") || "-" };
  Object.entries(c.conf).forEach(([k, v]) => { o[`conf: ${k}`] = v; });
  if (c.spark) Object.entries({ "Driver 核心": c.spark.driverCores, "Driver 記憶體": c.spark.driverMemory, "Executor 數量": c.spark.executorInstances, "Executor 核心": c.spark.executorCores, "Executor 記憶體": c.spark.executorMemory }).forEach(([k, v]) => { o[k] = String(v); });
  if (c.flink) Object.entries({ "Parallelism": c.flink.parallelism, "Task slots": c.flink.taskSlots, "JobManager 記憶體": c.flink.jobManagerMemory, "TaskManager 記憶體": c.flink.taskManagerMemory, "升級模式": c.flink.upgradeMode }).forEach(([k, v]) => { o[k] = String(v); });
  return o;
}

function VersionSide({ versions, currentVersion, draft, dirty, onLoad }: { versions: JobVersion[]; currentVersion?: number; draft: JobConfig | null; dirty: boolean; onLoad: (v: JobVersion) => void }) {
  const [tab, setTab] = useState<"list" | "compare">("list");
  const [a, setA] = useState<string>();
  const [b, setB] = useState<string>();
  const [onlyDiff, setOnlyDiff] = useState(true);
  const cfgOf = (k: string): JobConfig | null => (k === "draft" ? draft : versions.find((v) => String(v.version) === k)?.config ?? null);
  const name = (k: string) => (k === "draft" ? `編輯中${dirty ? "(未儲存)" : ""}` : `v${k}`);
  // defaults: previous version vs newest, or newest vs the form when there is only one version
  const defA = versions[1] ? String(versions[1].version) : versions[0] ? String(versions[0].version) : "draft";
  const defB = versions[1] ? String(versions[0].version) : "draft";
  const ak = a ?? defA, bk = b ?? defB;
  const compare = (x: string, y: string) => { setA(x); setB(y); setTab("compare"); };

  const A = cfgOf(ak), B = cfgOf(bk);
  let rows: { k: string; a?: string; b?: string; changed: boolean }[] = [];
  if (A && B) {
    const fa = flat(A), fb = flat(B);
    rows = Array.from(new Set([...Object.keys(fa), ...Object.keys(fb)])).map((k) => ({ k, a: fa[k], b: fb[k], changed: fa[k] !== fb[k] }));
  }
  const shown = onlyDiff ? rows.filter((r) => r.changed) : rows;
  const options = [{ k: "draft", t: name("draft") }, ...versions.map((v) => ({ k: String(v.version), t: `v${v.version}${v.version === currentVersion ? "(目前)" : ""}` }))];

  return (
    <aside className="panel side" aria-label="版本">
      <div className="tabs" role="tablist">
        <button role="tab" aria-selected={tab === "list"} onClick={() => setTab("list")}>版本參數 ({versions.length})</button>
        <button role="tab" aria-selected={tab === "compare"} onClick={() => setTab("compare")}>比較</button>
      </div>

      {tab === "list" && (
        <div className="vcards">
          {versions.length === 0 && <div className="dim pad">還沒有版本。儲存參數後會出現在這裡。</div>}
          {versions.map((v, n) => (
            <details key={v.version} className="vcard" open>
              <summary>
                <b>v{v.version}</b>
                {v.version === currentVersion && <span className="tag">目前</span>}
                <span className="dim">{ago(v.createdAt)}</span>
              </summary>
              {v.comment && <div className="vcomment">{v.comment}</div>}
              <dl className="pl">
                {Object.entries(flat(v.config)).map(([k, val]) => (<div key={k} className="prow"><dt>{k}</dt><dd className="mono">{val}</dd></div>))}
              </dl>
              <div className="acts">
                <button className="btn sm" onClick={() => onLoad(v)}>載入到表單</button>
                {versions[n + 1] && <button className="btn sm" onClick={() => compare(String(versions[n + 1].version), String(v.version))}>與上一版比較</button>}
                <button className="btn sm" onClick={() => compare(String(v.version), "draft")}>與編輯中比較</button>
              </div>
            </details>
          ))}
        </div>
      )}

      {tab === "compare" && (
        <div className="vcards">
          <div className="cmpsel">
            <label>左<select value={ak} onChange={(e) => setA(e.target.value)}>{options.map((o) => <option key={o.k} value={o.k}>{o.t}</option>)}</select></label>
            <span className="dim">→</span>
            <label>右<select value={bk} onChange={(e) => setB(e.target.value)}>{options.map((o) => <option key={o.k} value={o.k}>{o.t}</option>)}</select></label>
          </div>
          <label className="inline pad"><input type="checkbox" checked={onlyDiff} onChange={(e) => setOnlyDiff(e.target.checked)} /> 只看差異</label>
          <div className="diff">
            {ak === bk && <div className="dim">左右選了同一個版本。</div>}
            {(!A || !B) && <div className="dim">編輯中的設定格式有誤,無法比較。</div>}
            {A && B && ak !== bk && rows.every((r) => !r.changed) && <div className="dim">兩邊的參數完全相同。</div>}
            {ak !== bk && shown.map((r) => (
              <div key={r.k} className={`drow ${r.changed ? "chg" : ""}`}>
                <div className="dk">{r.k}</div>
                {r.changed ? (<><div className="del mono">{r.a ?? "(無)"}</div><div className="add mono">{r.b ?? "(無)"}</div></>) : <div className="mono">{r.a}</div>}
              </div>
            ))}
          </div>
        </div>
      )}
    </aside>
  );
}
