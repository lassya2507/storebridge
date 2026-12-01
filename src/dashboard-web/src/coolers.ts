// The cooler chart's data, and what it says in plain words. No React here (coolers.test.ts).
import { utcTime, type Alert } from "./alerts";

/** Five minutes of one cooler, as GET /api/stores/{store}/coolers sends it (ADR 016). */
export interface CoolerBucket {
  at: string;
  minC: number | null;
  maxC: number | null;
  defrosting: boolean;
}

export interface Cooler {
  assetId: string;
  buckets: CoolerBucket[];
}

/** The store's coolers over the 24 hours up to its latest reading, and the cooler rule's limit. */
export interface Coolers {
  limitC: number;
  from: string | null;
  to: string | null;
  coolers: Cooler[];
}

export const BUCKET_MINUTES = 5;

const finite = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);

/** The buckets that hold a temperature (a bucket may hold only defrost states). */
function read(c: Cooler) {
  return c.buckets.filter((b): b is CoolerBucket & { minC: number; maxC: number } => finite(b.minC) && finite(b.maxC));
}

/** One sentence per cooler, the chart's plain-words twin: latest, highest and when, warm blocks, defrosts. */
export function summarize(c: Cooler, limitC: number): string {
  const temps = read(c);
  if (temps.length === 0) return `${c.assetId}: no temperature readings in these 24 hours.`;
  const highest = temps.reduce((h, b) => (b.maxC > h.maxC ? b : h));
  const warm = temps.filter((b) => b.maxC >= limitC).length;
  let defrosts = 0;
  c.buckets.forEach((b, i) => {
    if (b.defrosting && !c.buckets[i - 1]?.defrosting) defrosts++;
  });
  const parts = [
    `latest ${temps.at(-1)!.maxC.toFixed(1)} °C`,
    `highest ${highest.maxC.toFixed(1)} °C at ${utcTime(highest.at)} UTC`,
    warm === 0 ? `never at or above ${limitC} °C` : `at or above ${limitC} °C in ${warm} five-minute block${warm === 1 ? "" : "s"}`,
    `${defrosts} defrost${defrosts === 1 ? "" : "s"}`,
  ];
  return `${c.assetId}: ${parts.join("; ")}.`;
}

/** Where everything goes on a chart of `width` by `height`, in the SVG's own units. */
export interface Chart {
  /** The highest temperature of each bucket, joined: "x,y x,y …". */
  line: string;
  /** Lowest to highest in each bucket. */
  bars: { x: number; y1: number; y2: number; warm: boolean }[];
  defrosts: { x: number; width: number }[];
  /** A warm alert for this cooler, from its first warm reading to when it fired. */
  alerts: { x: number; width: number }[];
  limitY: number;
  yTicks: { y: number; label: string }[];
  xTicks: { x: number; label: string }[];
}

export function chart(c: Cooler, view: Coolers, alerts: readonly Alert[], width: number, height: number): Chart {
  const from = Date.parse(view.from ?? ""), to = Date.parse(view.to ?? "");
  const temps = read(c);
  const low = Math.min(view.limitC - 3, ...temps.map((b) => b.minC));
  const high = Math.max(view.limitC + 3, ...temps.map((b) => b.maxC));
  const span = to - from || 1;
  const x = (t: number) => Math.min(width, Math.max(0, ((t - from) / span) * width));
  const y = (v: number) => height - ((v - low) / (high - low)) * height;
  const bucketWidth = (BUCKET_MINUTES * 60_000 / span) * width;
  const round = (v: number) => Math.round(v * 10) / 10;

  const ticks: { x: number; label: string }[] = [];
  for (let t = Math.ceil(from / 21_600_000) * 21_600_000; t <= to; t += 21_600_000) {
    ticks.push({ x: round(x(t)), label: utcTime(new Date(t).toISOString()) });
  }
  return {
    line: temps.map((b) => `${round(x(Date.parse(b.at)))},${round(y(b.maxC))}`).join(" "),
    bars: temps.map((b) => ({ x: round(x(Date.parse(b.at))), y1: round(y(b.maxC)), y2: round(y(b.minC)), warm: b.maxC >= view.limitC })),
    defrosts: c.buckets.filter((b) => b.defrosting).map((b) => ({ x: round(x(Date.parse(b.at))), width: round(bucketWidth) })),
    alerts: alerts
      .filter((a) => a.rule === "cooler_warm" && a.assetId === c.assetId)
      .map((a) => ({ start: x(Date.parse(a.evidenceFrom)), end: x(Date.parse(a.raisedAt)) }))
      .filter((a) => Number.isFinite(a.start) && Number.isFinite(a.end))
      .map((a) => ({ x: round(a.start), width: round(Math.max(a.end - a.start, 2)) })),
    limitY: round(y(view.limitC)),
    yTicks: [low, view.limitC, high].map((v) => ({ y: round(y(v)), label: `${round(v)} °C` })),
    xTicks: ticks,
  };
}
