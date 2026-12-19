import { useEffect, useState } from "react";
import Runs from "./pages/Runs";
import Jobs from "./pages/Jobs";
import Compute from "./pages/Compute";
import Catalog from "./pages/Catalog";
import Sql from "./pages/Sql";
import Files from "./pages/Files";

const NAV = [
  { sec: "工作區", items: [{ id: "files", label: "檔案", icon: "M3 2.5h6l4 4v7H3zM9 2.5v4h4" }] },
  { sec: "資料", items: [{ id: "catalog", label: "目錄", icon: "M8 2c3 0 5 .9 5 2s-2 2-5 2-5-.9-5-2 2-2 5-2ZM3 4v8c0 1.1 2 2 5 2s5-.9 5-2V4" }] },
  { sec: "任務與流程", items: [{ id: "jobs", label: "任務", icon: "M2 3.5h12v9H2zM2 6.5h12" }, { id: "runs", label: "執行紀錄", icon: "M8 2a6 6 0 1 0 0 12A6 6 0 0 0 8 2ZM6.5 5.5v5l4-2.5-4-2.5Z" }] },
  { sec: "運算", items: [{ id: "compute", label: "Compute", icon: "M3 3h10v10H3zM6 6h4v4H6z" }] },
  { sec: "SQL", items: [{ id: "sql", label: "SQL Editor", icon: "M5 5 2 8l3 3M11 5l3 3-3 3M9 3.5l-2 9" }] },
];

const PAGES: Record<string, (p: { param?: string }) => JSX.Element> = { jobs: Jobs, runs: Runs, files: Files, catalog: Catalog, compute: Compute, sql: Sql };

function useRoute(): { page: string; param?: string } {
  const read = () => { const [p, param] = location.hash.replace(/^#\/?/, "").split("/"); return { page: p in PAGES ? p : "jobs", param }; };
  const [r, setR] = useState(read);
  useEffect(() => { const f = () => setR(read()); addEventListener("hashchange", f); return () => removeEventListener("hashchange", f); }, []);
  return r;
}

export default function App() {
  const { page: route, param } = useRoute();
  const Page = PAGES[route];
  const [theme, setTheme] = useState<"light" | "dark" | undefined>();
  useEffect(() => { if (theme) document.documentElement.dataset.theme = theme; }, [theme]);
  return (
    <>
      <header className="top">
        <div className="logo">
          <svg width="22" height="22" viewBox="0 0 24 24" aria-hidden><path d="M12 2 2 7.5l10 5.5 10-5.5L12 2Z" fill="#ff3621" /><path d="m2 12 10 5.5L22 12M2 16.5 12 22l10-5.5" fill="none" stroke="#ff3621" strokeWidth="2" /></svg>
          Data Platform
        </div>
        <div className="search">搜尋任務、實例、資料表</div>
        <span className="ws">kind-dataplatform</span>
        <button className="btn themebtn" onClick={() => setTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark")}>深色 / 淺色</button>
        <div className="avatar" title="jimmy">J</div>
      </header>
      <div className="app">
        <aside className="rail">
          <nav aria-label="主選單">
            {NAV.map((g) => (
              <div key={g.sec}>
                <div className="sec">{g.sec}</div>
                {g.items.map((it) => (
                  <a key={it.id} href={`#/${it.id}`} aria-current={route === it.id ? "page" : undefined}>
                    <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" aria-hidden><path d={it.icon} /></svg>
                    {it.label}
                  </a>
                ))}
              </div>
            ))}
          </nav>
          <div className="env"><span>catalog: iceberg (jdbc)</span><span>storage: s3://warehouse</span></div>
        </aside>
        <main><Page param={param} /></main>
      </div>
    </>
  );
}
