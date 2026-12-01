import { expect, it } from "vitest";
import { arrive, describe, keyOf, utcDayTime, utcTime } from "./alerts";
import { alert } from "./testing";

it("says a warm cooler in plain words: which, how warm, how long, since when", () => {
  const d = describe(alert());
  expect(d.title).toBe("COOLER-01 has been at or above 5 °C for 45 minutes");
  expect(d.detail).toBe("Warm since 11:47 UTC; the alert fired at 12:49 UTC.");
  expect(d.check).toContain("probe thermometer");
});

it("says which export did not arrive, when it was due and the grace that passed", () => {
  const d = describe(alert({
    rule: "missing_export", assetId: "pos-export", evidenceFrom: "2026-11-23T19:00:00+00:00", raisedAt: "2026-11-23T19:15:00+00:00",
    severity: "warning", detail: { file: "pos_STORE-001_20261123_1900.csv", grace_minutes: 15 },
  }));
  expect(d.title).toBe("The till's 19:00 export did not arrive");
  expect(d.detail).toBe("pos_STORE-001_20261123_1900.csv was due at 19:00 UTC; 15 minutes' grace have passed.");
  expect(d.check).toContain("till PC is on");
});

it.each([
  ["Rejected", "a column it reads is missing", "column map"],
  ["TooLarge", "over the agent's size limit", "so large"],
  ["Refused", "a link, or a file the agent may not open", "plain file"],
  ["Empty", "empty (zero bytes)", "ran to the end"],
  ["Weird", "recorded it as Weird", "agent's log"],
])("says why a file was not read (%s) and what to check", (outcome, why, check) => {
  const d = describe(alert({ rule: "file_not_read", assetId: "pos_x.csv", severity: "warning", detail: { outcome, connector: "POS" } }));
  expect(d.title).toBe("pos_x.csv arrived but was not read");
  expect(d.detail).toContain(why);
  expect(d.detail).toContain("None of its rows are in the cloud.");
  expect(d.check).toContain(check);
});

it("gives the agent's own reason a file was not read, as text, so a renamed column is named", () => {
  const reason = "column 'Price' (for UnitPrice) is not in the header. The header has: Invoice, StockCode, <b>UnitPrice</b>";
  const d = describe(alert({ rule: "file_not_read", assetId: "pos_x.csv", severity: "warning", detail: { outcome: "Rejected", connector: "POS", reason } }));
  expect(d.detail).toBe(
    "The agent rejected the whole file, for example because a column it reads is missing, as after a till update. " +
      `The agent's reason: ${reason}. None of its rows are in the cloud.`,
  );
  // An alert from before the agent said why: as before, with no reason line.
  const older = describe(alert({ rule: "file_not_read", assetId: "pos_x.csv", severity: "warning", detail: { outcome: "Rejected", connector: "POS", reason: null } }));
  expect(older.detail).not.toContain("reason");
});

it("counts the rows set aside and the rows stored separately, as the agent does", () => {
  const d = describe(alert({ rule: "rows_quarantined", assetId: "pos_bad_quote.csv", severity: "info", detail: { quarantined: 2, lines: 120 } }));
  expect(d.title).toBe("2 rows in pos_bad_quote.csv were set aside");
  expect(d.detail).toBe("120 rows were stored. The rows set aside are kept with the reason, not lost.");
});

it("shows a rule it has no words for by its name, rather than hiding it", () => {
  expect(describe(alert({ rule: "door_open", assetId: "DOOR-2" }))).toEqual({ title: "door_open: DOOR-2", detail: "", check: "" });
});

it.each([null, [], "text", { limit_c: "5", minutes: null }, { limit_c: Infinity, minutes: NaN }])(
  "shows ? for a detail that is not what it should be (%j), never a crash or a made-up number",
  (detail) => {
    expect(describe(alert({ detail })).title).toBe("COOLER-01 has been at or above ? °C for ? minutes");
  },
);

it("shows times in UTC whatever offset the server wrote, and ? for anything that is not a time", () => {
  expect(utcTime("2026-11-23T13:49:00+01:00")).toBe("12:49");
  expect(utcDayTime("2026-11-23T12:49:00Z")).toBe("23 Nov, 12:49 UTC");
  expect(utcTime("not a time")).toBe("?");
});

it("keys an alert as the database does: rule, asset and when the evidence began", () => {
  expect(keyOf(alert())).toBe(keyOf(alert({ createdAt: "2026-12-01T00:00:00Z", severity: "info" })));
  expect(keyOf(alert())).not.toBe(keyOf(alert({ evidenceFrom: "2026-11-23T15:00:00+00:00" })));
  expect(keyOf(alert({ rule: "x,y", assetId: "z" }))).not.toBe(keyOf(alert({ rule: "x", assetId: "y,z" })));
  expect(keyOf(alert({ rule: "x\u0000y", assetId: "z" }))).not.toBe(keyOf(alert({ rule: "x", assetId: "y\u0000z" })));
});

it("marks as new only what arrives after the first read, once, until marked as seen", () => {
  const a = alert();
  const b = alert({ assetId: "COOLER-02" });
  const c = alert({ assetId: "COOLER-03" });

  const first = arrive([a], null, new Set());
  expect([...first.fresh]).toEqual([]); // what is there when the page opens is not new

  const second = arrive([b, a], first.known, first.fresh);
  expect([...second.fresh]).toEqual([keyOf(b)]);

  const third = arrive([c, b, a], second.known, second.fresh);
  expect([...third.fresh].sort()).toEqual([keyOf(b), keyOf(c)].sort()); // still new until marked seen
  expect(arrive([c, b, a], third.known, new Set()).fresh.size).toBe(0); // marked seen, read again: nothing new
});
