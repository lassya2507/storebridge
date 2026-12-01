import { chart, summarize, type Sales } from "./sales";

const W = 720;
const H = 140;
const LEFT = 70;
const BOTTOM = 22;

/** The store's sales per half hour on its latest trading day: the sentence first, then the chart it describes. */
export function SalesChart({ view }: { view: Sales | null }) {
  if (view === null) return <p className="status">Reading…</p>;
  if (view.buckets.length === 0) return <p className="status">No sales for this store yet.</p>;
  const sentence = summarize(view);
  const c = chart(view, W, H);
  return (
    <div className="sales">
      <p>{sentence}</p>
      <svg viewBox={`0 0 ${W + LEFT} ${H + BOTTOM}`} role="img" aria-label={sentence} className="chart">
        <g transform={`translate(${LEFT},0)`}>
          {c.closed.map((g) => (
            <rect key={`c${g.x}`} className="closed" x={g.x} y={0} width={g.width} height={H} />
          ))}
          {c.gaps.map((g) => (
            <rect key={`g${g.x}`} className="no-sales" x={g.x} y={0} width={g.width} height={H} />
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
          <line className="zero" x1={0} x2={W} y1={c.zeroY} y2={c.zeroY} />
          {c.bars.map((b) => (
            <rect key={b.key} className="sale" x={b.x} y={b.y} width={b.width} height={b.height}>
              <title>{b.title}</title>
            </rect>
          ))}
        </g>
      </svg>
    </div>
  );
}
