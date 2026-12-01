// The sales panel's data, and what it says in plain words. No React here (sales.test.ts).
import { utcTime } from "./alerts";

/** Half an hour of the store's tills, as GET /api/stores/{store}/sales sends it (ADR 016). */
export interface SalesBucket {
  at: string;
  /** Receipts that are not cancellations: quantity times unit price, a returned line counting against its receipt. */
  sales: number;
  /** What cancellations reversed, as a positive amount. */
  cancelled: number;
  receipts: number;
}

/**
 * The store's sales on its latest trading day, per half hour of its own clock. A half hour with no
 * sales has no bucket. Everything but the currency is null until the store has a sale.
 */
export interface Sales {
  currency: string;
  bucketMinutes: number;
  /** The trading day, by the store's clock: "2026-11-23". */
  day: string | null;
  /** When the store opened and closed that day: only between them is a half hour with no sales named. */
  opens: string | null;
  closes: string | null;
  /** The chart's span: the opening hours, widened to any half hour sold in outside them. */
  from: string | null;
  to: string | null;
  latestSaleAt: string | null;
  buckets: SalesBucket[];
}

/** The most empty stretches named in the sentence; the chart shows them all. */
export const GAPS_NAMED = 3;

const finite = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);
const dayFormat = new Intl.DateTimeFormat("en-GB", { timeZone: "UTC", day: "numeric", month: "short" });

/** The buckets the page can use, oldest first: a time it can read and numbers that are numbers. */
function read(s: Sales) {
  return s.buckets
    .filter((b) => Number.isFinite(Date.parse(b.at)) && finite(b.sales) && finite(b.cancelled) && finite(b.receipts))
    .sort((a, b) => Date.parse(a.at) - Date.parse(b.at));
}

/** "£2,264.40"; an amount in a currency this browser cannot name is shown with its code. */
export function money(amount: number, currency: string): string {
  try {
    return new Intl.NumberFormat("en-GB", { style: "currency", currency }).format(amount);
  } catch {
    return `${amount.toFixed(2)} ${currency}`;
  }
}

/**
 * The stretches with no sales while the store was open, from its opening to its latest half hour
 * that sold: one per run of empty half hours, as [from, to). A missing till export is one of these,
 * the first of the day included; the hours the store was closed never are.
 */
export function gaps(s: Sales): { from: number; to: number }[] {
  const opens = Date.parse(s.opens ?? ""), closes = Date.parse(s.closes ?? "");
  const step = s.bucketMinutes * 60_000;
  const sold = new Set(read(s).map((b) => Date.parse(b.at)));
  if (!Number.isFinite(opens) || !Number.isFinite(closes) || sold.size === 0 || !(step >= 60_000)) return [];
  const end = Math.min(closes, Math.max(...sold));
  const out: { from: number; to: number }[] = [];
  for (let t = opens; t < end; t += step) {
    if (sold.has(t)) continue;
    const last = out.at(-1);
    if (last?.to === t) last.to = t + step;
    else out.push({ from: t, to: t + step });
  }
  return out;
}

const span = (from: number, to: number) => `${utcTime(new Date(from).toISOString())}–${utcTime(new Date(to).toISOString())}`;
const dayName = (day: string | null) => {
  const t = Date.parse(`${day}T00:00:00Z`);
  return Number.isFinite(t) ? dayFormat.format(t) : "?";
};

/** The chart's plain-words twin: the day's total and receipts, the busiest half hour, cancellations, and any half hours with none while open. */
export function summarize(s: Sales): string {
  const buckets = read(s);
  if (buckets.length === 0) return "No sales from this store yet.";
  const step = s.bucketMinutes * 60_000;
  const busiest = buckets.reduce((b, x) => (x.sales > b.sales ? x : b));
  const receipts = buckets.reduce((t, b) => t + b.receipts, 0);
  const cancelled = buckets.reduce((t, b) => t + b.cancelled, 0);
  const parts = [
    `${dayName(s.day)}: ${money(buckets.reduce((t, b) => t + b.sales, 0), s.currency)} from ${receipts.toLocaleString("en-GB")} receipt${receipts === 1 ? "" : "s"}, up to ${utcTime(s.latestSaleAt ?? buckets.at(-1)!.at)} UTC`,
    `busiest ${span(Date.parse(busiest.at), Date.parse(busiest.at) + step)} UTC (${money(busiest.sales, s.currency)})`,
    cancelled === 0 ? "nothing cancelled" : `${money(cancelled, s.currency)} cancelled`,
  ];
  let sentence = `${parts.join("; ")}.`;
  const empty = gaps(s);
  if (empty.length > 0) {
    const named = empty.slice(0, GAPS_NAMED).map((g) => span(g.from, g.to));
    const more = empty.length - named.length;
    sentence += ` No sales arrived for ${named.join(", ")} UTC${more > 0 ? `, and ${more} more stretch${more === 1 ? "" : "es"}` : ""}.`;
  }
  return sentence;
}

/** Where everything goes on a chart of `width` by `height`, in the SVG's own units. */
export interface Chart {
  bars: { key: string; x: number; y: number; width: number; height: number; title: string }[];
  /** A stretch with no sales while the store was open. */
  gaps: { x: number; width: number }[];
  /** Before opening and after closing, where the chart reaches there. */
  closed: { x: number; width: number }[];
  zeroY: number;
  yTicks: { y: number; label: string }[];
  xTicks: { x: number; label: string }[];
}

const THREE_HOURS = 10_800_000;

export function chart(s: Sales, width: number, height: number): Chart {
  const buckets = read(s);
  const from = Date.parse(s.from ?? ""), to = Date.parse(s.to ?? "");
  const opens = Date.parse(s.opens ?? ""), closes = Date.parse(s.closes ?? "");
  const step = s.bucketMinutes * 60_000;
  const range = to - from || 1;
  const low = Math.min(0, ...buckets.map((b) => b.sales));
  const high = Math.max(0, ...buckets.map((b) => b.sales)) || 1;
  const x = (t: number) => Math.min(width, Math.max(0, ((t - from) / range) * width));
  const y = (v: number) => height - ((v - low) / (high - low)) * height;
  const round = (v: number) => Math.round(v * 10) / 10;
  const barWidth = Math.max(1, (step / range) * width - 1);

  const ticks: { x: number; label: string }[] = [];
  for (let t = Math.ceil(from / THREE_HOURS) * THREE_HOURS; t <= to; t += THREE_HOURS) {
    ticks.push({ x: round(x(t)), label: utcTime(new Date(t).toISOString()) });
  }
  return {
    bars: buckets.map((b) => {
      const at = Date.parse(b.at);
      const top = y(Math.max(0, b.sales)), bottom = y(Math.min(0, b.sales));
      return {
        key: b.at,
        x: round(x(at)),
        y: round(top),
        width: round(barWidth),
        height: round(Math.max(bottom - top, 0.5)),
        title: `${span(at, at + step)} UTC: ${money(b.sales, s.currency)} from ${b.receipts} receipt${b.receipts === 1 ? "" : "s"}` +
          (b.cancelled > 0 ? `; ${money(b.cancelled, s.currency)} cancelled` : ""),
      };
    }),
    gaps: gaps(s).map((g) => ({ x: round(x(g.from)), width: round(x(g.to) - x(g.from)) })),
    closed: [
      { start: from, end: opens },
      { start: closes, end: to },
    ]
      .filter((c) => Number.isFinite(c.start) && Number.isFinite(c.end) && c.end > c.start)
      .map((c) => ({ x: round(x(c.start)), width: round(x(c.end) - x(c.start)) })),
    zeroY: round(y(0)),
    yTicks: [...new Set([low, 0, high])].map((v) => ({ y: round(y(v)), label: money(v, s.currency) })),
    xTicks: ticks,
  };
}
