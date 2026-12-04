import { expect, it } from "vitest";
import { arrive, describe, keyOf, pageTitle, popUps, utcDayTime, utcTime } from "./alerts";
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

it("tells store IT to map a renamed column and restart the agent, which reads the file again by itself: no new export", () => {
  const d = describe(alert({ rule: "file_not_read", assetId: "pos_x.csv", severity: "warning", detail: { outcome: "Rejected" } }));
  expect(d.check).toContain("restart the agent: it then reads this file again by itself");
  expect(d.check).not.toMatch(/then export the file again/);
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
  expect(describe(alert({ rule: "door_open", assetId: "DOOR-2" }))).toEqual({ title: "door_open: DOOR-2", detail: "", check: "", since: "" });
});

it("says what the events show happened since, and leaves nothing to check once the file has come or been read", () => {
  const cooled = describe(alert({ since: { what: "cooled", at: "2026-11-23T13:50:00Z", value_c: 4.2 } }));
  expect(cooled.since).toBe("Back below 5 °C at 13:50 UTC (4.2 °C).");
  expect(cooled.check).toContain("probe thermometer"); // the food was still warm for that long

  const export_ = { rule: "missing_export", assetId: "pos-export", evidenceFrom: "2026-11-23T19:00:00Z", severity: "warning", detail: { file: "f.csv", grace_minutes: 15 } };
  const arrived = describe(alert({ ...export_, since: { what: "arrived", at: "2026-11-23T19:41:00Z", outcome: "Processed", rows: 12 } }));
  expect([arrived.since, arrived.check]).toEqual(["It arrived 23 Nov, 19:41 UTC; its 12 rows are in the cloud.", ""]);
  const refused = describe(alert({ ...export_, since: { what: "arrived", at: "2026-11-23T19:41:00Z", outcome: "Rejected", rows: 0 } }));
  expect(refused.since).toBe("It arrived 23 Nov, 19:41 UTC but was not read: see the alert for that file.");
  expect(refused.check).toContain("till PC is on");

  const notRead = { rule: "file_not_read", assetId: "pos_x.csv", severity: "warning", detail: { outcome: "Rejected", reason: "column 'Price'" } };
  const read = describe(alert({ ...notRead, since: { what: "read", at: "2026-11-23T10:40:00Z", rows: 5 } }));
  expect(read).toEqual({
    title: "pos_x.csv arrived but was not read",
    detail: "The agent rejected the whole file, for example because a column it reads is missing, as after a till update. The agent's reason: column 'Price'.",
    check: "",
    since: "Read 23 Nov, 10:40 UTC: 5 rows stored.",
  });

  const cut = { rule: "rows_quarantined", assetId: "pos_cut.csv", severity: "info", detail: { quarantined: 1, lines: 3 } };
  expect(describe(alert({ ...cut, since: { what: "completed", at: "2026-11-23T10:40:00Z", rows: 1 } })).since)
    .toBe("1 cut-off row completed by a later read and stored 23 Nov, 10:40 UTC.");
  expect(describe(alert({ ...cut, since: { what: "completed", at: "2026-11-23T10:40:00Z", rows: 2 } })).since)
    .toBe("2 cut-off rows completed by a later read and stored 23 Nov, 10:40 UTC.");
});

it.each([undefined, null, "read", [], { what: "arrived" }, { what: "<b>read</b>" }])(
  "says nothing has happened since when the events show nothing for this alert (%j), and keeps what to check",
  (since) => {
    const d = describe(alert({ rule: "file_not_read", assetId: "pos_x.csv", severity: "warning", detail: { outcome: "Rejected" }, since }));
    expect(d.since).toBe("");
    expect(d.detail).toContain("None of its rows are in the cloud.");
    expect(d.check).toContain("column map");
  },
);

it("shows ? for what happened since when a field is not what it should be, never a made-up time or count", () => {
  const d = describe(alert({ rule: "file_not_read", assetId: "pos_x.csv", detail: { outcome: "Rejected" }, since: { what: "read", at: "soon", rows: "5" } }));
  expect(d.since).toBe("Read ?: ? rows stored.");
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

it("pops up only the new alerts, newest first as the server sends them, at most three, and counts the rest", () => {
  const [a, b, c, d, e] = ["COOLER-01", "COOLER-02", "COOLER-03", "COOLER-04", "COOLER-05"].map((assetId) => alert({ assetId }));
  const got = [e!, d!, c!, b!, a!]; // the server's order: newest first

  expect(popUps(got, new Set())).toEqual({ shown: [], more: 0 }); // nothing new, nothing pops up
  expect(popUps(got, new Set([keyOf(b!), keyOf(d!)]))).toEqual({ shown: [d, b], more: 0 }); // only the new, in order
  expect(popUps(got, new Set(got.map(keyOf)))).toEqual({ shown: [e, d, c], more: 2 });
  expect(popUps([a!], new Set([keyOf(a!), keyOf(b!)]))).toEqual({ shown: [a], more: 0 }); // a key no longer read: not counted
});

it("puts the count of new alerts first in the tab's title, and none when nothing is new", () => {
  expect(pageTitle("STORE-001", 0)).toBe("STORE-001 · StoreBridge");
  expect(pageTitle("STORE-001", 2)).toBe("(2) STORE-001 · StoreBridge");
});
