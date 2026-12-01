import type { Alert } from "./alerts";
import { chart, summarize, type Cooler, type Coolers as CoolersView } from "./coolers";

const W = 720;
const H = 160;
const LEFT = 52;
const BOTTOM = 22;

/** Each cooler over the last 24 hours against the limit: the sentence first, then the chart it describes. */
export function CoolerCharts({ view, alerts }: { view: CoolersView | null; alerts: readonly Alert[] }) {
  if (view === null) return <p className="status">Reading…</p>;
  if (view.coolers.length === 0) return <p className="status">No cooler readings for this store yet.</p>;
  return (
    <ul className="coolers">
      {view.coolers.map((c) => (
        <CoolerChart key={c.assetId} cooler={c} view={view} alerts={alerts} />
      ))}
    </ul>
  );
}

function CoolerChart({ cooler, view, alerts }: { cooler: Cooler; view: CoolersView; alerts: readonly Alert[] }) {
  const sentence = summarize(cooler, view.limitC);
  const c = chart(cooler, view, alerts, W, H);
  return (
    <li className="cooler">
      <h3>{cooler.assetId}</h3>
      <p>{sentence}</p>
      <svg viewBox={`0 0 ${W + LEFT} ${H + BOTTOM}`} role="img" aria-label={sentence} className="chart">
        <g transform={`translate(${LEFT},0)`}>
          {c.defrosts.map((d, i) => (
            <rect key={`d${i}`} className="defrost" x={d.x} y={0} width={d.width} height={H} />
          ))}
          {c.alerts.map((a, i) => (
            <rect key={`a${i}`} className="warm-alert" x={a.x} y={0} width={a.width} height={H} />
          ))}
          {c.yTicks.map((t) => (
            <text key={t.label} className="tick" x={-6} y={t.y} textAnchor="end" dominantBaseline="middle">
              {t.label}
            </text>
          ))}
          {c.xTicks.map((t) => (
            <text key={t.label} className="tick" x={t.x} y={H + 16} textAnchor="middle">
              {t.label}
            </text>
          ))}
          <line className="limit" x1={0} x2={W} y1={c.limitY} y2={c.limitY} />
          {c.bars.map((b, i) => (
            <line key={`b${i}`} className={b.warm ? "bar warm" : "bar"} x1={b.x} x2={b.x} y1={b.y1} y2={b.y2} />
          ))}
          <polyline className="temperature" points={c.line} />
        </g>
      </svg>
    </li>
  );
}
