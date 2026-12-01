import { expect, it } from "vitest";
import { chart, gaps, money, summarize, type Sales } from "./sales";

/** A trading day on 23 Nov, open `hours` (UTC, as London's clock is in November), its latest sale `latest`. */
const day = (buckets: [string, number, number, number][], hours: [string, string] = ["07:00", "22:00"], latest = "21:59"): Sales => ({
  currency: "GBP",
  bucketMinutes: 30,
  day: "2026-11-23",
  opens: `2026-11-23T${hours[0]}:00Z`,
  closes: `2026-11-23T${hours[1]}:00Z`,
  from: `2026-11-23T${hours[0]}:00Z`,
  to: `2026-11-23T${hours[1]}:00Z`,
  latestSaleAt: `2026-11-23T${latest}:00Z`,
  buckets: buckets.map(([hhmm, sales, cancelled, receipts]) => ({ at: `2026-11-23T${hhmm}:00Z`, sales, cancelled, receipts })),
});

it("says the day's total, the receipts, the busiest half hour, what was cancelled, and where no sales arrived", () => {
  const s = day([
    ["18:00", 2052.71, 0, 59],
    ["19:00", 888.2, 12.5, 42], // 18:30 to 19:00: the export that never came
    ["19:30", 2002.13, 0, 60], // the most receipts, but not the most sold
  ], ["18:00", "22:00"], "19:58");
  expect(summarize(s)).toBe(
    "23 Nov: £4,943.04 from 161 receipts, up to 19:58 UTC; busiest 18:00–18:30 UTC (£2,052.71); £12.50 cancelled. No sales arrived for 18:30–19:00 UTC.",
  );
});

it("names the day's first export when it never came, and never the hours the store was closed", () => {
  // Open at 07:00, the first sales from 07:30: the 07:30 export (07:00 to 07:30) never came.
  expect(summarize(day([["07:30", 5, 0, 1], ["08:00", 5, 0, 1]]))).toMatch(/ No sales arrived for 07:00–07:30 UTC\.$/);
  // Sold before opening and after closing: only the open half hours without sales are named.
  const s = day([["06:00", 1, 0, 1], ["08:00", 1, 0, 1], ["21:30", 1, 0, 1], ["22:30", 1, 0, 1]]);
  expect(gaps(s).map((g) => [new Date(g.from).toISOString().slice(11, 16), new Date(g.to).toISOString().slice(11, 16)]))
    .toEqual([["07:00", "08:00"], ["08:30", "21:30"]]);
});

it("joins empty half hours in a row into one stretch, names three, and counts the rest", () => {
  const s = day([["07:00", 1, 0, 1], ["09:00", 1, 0, 1], ["10:00", 1, 0, 1], ["11:00", 1, 0, 1], ["12:00", 1, 0, 1], ["12:30", 1, 0, 1]]);
  expect(gaps(s).length).toBe(4);
  expect(summarize(s)).toMatch(/ No sales arrived for 07:30–09:00, 09:30–10:00, 10:30–11:00 UTC, and 1 more stretch\.$/);
  expect(summarize(day([["07:00", 1, 0, 1], ["07:30", 1, 0, 1]]))).not.toContain("No sales arrived");
});

it("says nothing cancelled and one receipt plainly, and says when there are no sales", () => {
  expect(summarize(day([["07:00", 0.1, 0, 1], ["07:30", 0.2, 0, 0]]))).toBe(
    "23 Nov: £0.30 from 1 receipt, up to 21:59 UTC; busiest 07:30–08:00 UTC (£0.20); nothing cancelled.",
  );
  expect(summarize(day([]))).toBe("No sales from this store yet.");
});

it("leaves out a half hour it cannot read, and shows a currency it cannot name by its code", () => {
  const s = day([["07:00", 5, 0, 1]]);
  s.buckets.push({ at: "not a time", sales: 900, cancelled: 0, receipts: 1 }, { at: "2026-11-23T09:00:00Z", sales: null as unknown as number, cancelled: 0, receipts: 1 });
  expect(summarize(s)).toBe("23 Nov: £5.00 from 1 receipt, up to 21:59 UTC; busiest 07:00–07:30 UTC (£5.00); nothing cancelled.");
  expect(money(12.5, "EUR")).toBe("€12.50");
  expect(money(12.5, "not a code")).toBe("12.50 not a code");
});

it("draws a bar per half hour from zero, grey where none arrived while open, pale where closed, a returned half hour below zero", () => {
  const s = day([["12:00", 100, 0, 3], ["13:00", 50, 2, 1], ["13:30", -20, 0, 1]], ["12:00", "20:00"]);
  s.to = "2026-11-24T00:00:00Z"; // a sale late in the evening widened the chart past closing
  const c = chart(s, 480, 120); // 12 hours across 480: 20 units a half hour
  expect(c.bars.map((b) => [b.x, b.width])).toEqual([[0, 19], [40, 19], [60, 19]]);
  // 120 units from -20 to 100: zero sits 20 units up from the bottom.
  expect(c.zeroY).toBe(100);
  expect(c.bars[0]).toMatchObject({ y: 0, height: 100, title: "12:00–12:30 UTC: £100.00 from 3 receipts" });
  expect(c.bars[1]).toMatchObject({ y: 50, height: 50, title: "13:00–13:30 UTC: £50.00 from 1 receipt; £2.00 cancelled" });
  expect(c.bars[2]).toMatchObject({ y: 100, height: 20 });
  expect(c.gaps).toEqual([{ x: 20, width: 20 }]);
  expect(c.closed).toEqual([{ x: 320, width: 160 }]);
  expect(c.yTicks.map((t) => t.label)).toEqual(["-£20.00", "£0.00", "£100.00"]);
  expect(c.xTicks.map((t) => t.label)).toEqual(["12:00", "15:00", "18:00", "21:00", "00:00"]);
});
