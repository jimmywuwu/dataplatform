import { api } from "../api";
import { ErrorBox, usePoll } from "../ui";

export default function Compute() {
  const q = usePoll(() => api.queues(), []);
  return (
    <>
      <div className="crumb">運算 <span>›</span> <b>佇列與配額</b></div>
      <div className="head"><h1>Compute</h1></div>
      <p className="sub">每個佇列對應一個 Kueue ClusterQueue。實例會先在佇列排隊,配額足夠才會啟動。</p>
      <ErrorBox error={q.error} />
      <div className="cards">
        {(q.data ?? []).map((x) => (
          <section className="panel card" key={x.name}>
            <h3>{x.name}</h3>
            <Meter label="CPU" used={x.cpuUsed} quota={x.cpuQuota} unit="core" />
            <Meter label="記憶體" used={x.memUsedGiB} quota={x.memQuotaGiB} unit="GiB" />
            <div className="dim">排隊中 {x.pending} 個實例</div>
          </section>
        ))}
      </div>
    </>
  );
}

function Meter({ label, used, quota, unit }: { label: string; used: number; quota: number; unit: string }) {
  const pct = quota ? Math.min(100, Math.round((used / quota) * 100)) : 0;
  return (
    <div>
      <div className="between"><span>{label}</span><span className="mono">{used} / {quota} {unit}</span></div>
      <div className="bar"><i style={{ width: `${pct}%` }} className={pct > 85 ? "hot" : ""} /></div>
    </div>
  );
}
