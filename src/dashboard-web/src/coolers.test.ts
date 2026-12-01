import { expect, it } from "vitest";
import { chart, summarize, type Cooler, type Coolers } from "./coolers";
import { alert } from "./testing";

const at = (h: number, m = 0) => new Date(Date.UTC(2026, 10, 23, h, m)).toISOString();
const bucket = (h: number, m: number, minC: number | null, maxC: number | null, defrosting = false) => ({ at: at(h, m), minC, maxC, defrosting });

const cooler: Cooler = {
  assetId: "COOLER-01",
  buckets: [
    bucket(11, 40, 3.1, 3.4),
    bucket(11, 45, 3.2, 6.0, true), // a defrost, warm in it
    bucket(11, 50, 5.5, 17.2, true),
    bucket(11, 55, null, null, true), // only defrost states: no temperature
    bucket(12, 0, 3.0, 3.3),
    bucket(12, 5, 2.9, 3.2, true), // a second defrost
  ],
};
const view: Coolers = { limitC: 5, from: at(0, 5), to: at(12, 5), coolers: [cooler] };

it("says a cooler's day in one sentence: latest, highest and when, warm blocks, defrosts", () => {
  expect(summarize(cooler, 5)).toBe(
    "COOLER-01: latest 3.2 °C; highest 17.2 °C at 11:50 UTC; at or above 5 °C in 2 five-minute blocks; 2 defrosts.",
  );
});

it("says so when a cooler never reached the limit, or had no temperature at all", () => {
  expect(summarize({ assetId: "C2", buckets: [bucket(1, 0, 2, 3)] }, 5)).toBe(
    "C2: latest 3.0 °C; highest 3.0 °C at 01:00 UTC; never at or above 5 °C; 0 defrosts.",
  );
  expect(summarize({ assetId: "C3", buckets: [bucket(1, 0, null, null, true)] }, 5)).toBe("C3: no temperature readings in these 24 hours.");
});

it("draws the limit where 5 °C is, marks warm bars, shades defrosts, and skips buckets with no temperature", () => {
  const c = chart(cooler, view, [], 720, 160);
  // The scale runs from 2 °C (the limit less 3) to 17.2 °C (the highest): 5 °C sits at 160 - (3 / 15.2) * 160.
  expect(c.limitY).toBeCloseTo(128.4, 1);
  expect(c.yTicks.map((t) => t.label)).toEqual(["2 °C", "5 °C", "17.2 °C"]);
  expect(c.bars).toHaveLength(5);
  expect(c.bars.map((b) => b.warm)).toEqual([false, true, true, false, false]);
  expect(c.defrosts).toHaveLength(4);
  expect(c.line.split(" ")).toHaveLength(5);
  expect(c.xTicks.map((t) => t.label)).toEqual(["06:00", "12:00"]); // every 6 hours, in UTC
});

it("marks a warm alert from its first warm reading to when it fired, for its own cooler only", () => {
  const warm = alert({ assetId: "COOLER-01", evidenceFrom: at(11, 45), raisedAt: at(12, 0) });
  const other = alert({ assetId: "COOLER-02", evidenceFrom: at(11, 0), raisedAt: at(11, 30) });
  const notWarm = alert({ rule: "missing_export", assetId: "COOLER-01" });
  const c = chart(cooler, view, [warm, other, notWarm], 720, 160);

  expect(c.alerts).toHaveLength(1);
  expect(c.alerts[0]!.x).toBeCloseTo(((11 * 60 + 40) / (12 * 60)) * 720, 0); // 11:45 on a 00:05-12:05 axis
  expect(c.alerts[0]!.width).toBeCloseTo((15 / (12 * 60)) * 720, 0);
});
