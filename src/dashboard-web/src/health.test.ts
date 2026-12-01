import { expect, it } from "vitest";
import { delay, describeFeed, files, problems, type FeedHealth, type Health } from "./health";

const feed = (over: Partial<FeedHealth> = {}): FeedHealth => ({
  connector: "POS", records: 9214, lastReceivedAt: "2026-11-30T19:12:03Z", lastDelaySeconds: 0.8,
  files: [{ outcome: "Processed", files: 29, reads: 29 }], ...over,
});
const healthy: Health = { now: "2026-11-30T19:12:05Z", feeds: [feed()], quarantinedRows: 0, resolved: 0, reasons: [], rejected: [], deadLettered: 0 };

it("says each feed's day in one line: records, files, when last heard, store to cloud", () => {
  expect(describeFeed(feed())).toBe("9,214 records; 29 files read; last heard 30 Nov, 19:12 UTC, under a second from the store to the cloud.");
});

it("says what became of every file, and that a growing log was read again", () => {
  expect(files(feed({ files: [
    { outcome: "Processed", files: 2, reads: 20 }, { outcome: "Duplicate", files: 1, reads: 1 },
    { outcome: "Rejected", files: 1, reads: 1 }, { outcome: "TooLarge", files: 2, reads: 2 }, { outcome: "Odd", files: 1, reads: 1 },
  ] }))).toBe(
    "2 files read 20 times, 1 duplicate file not read again, 1 file not read (rejected), 2 files not read (too large), 1 file not read (Odd)",
  );
  expect(files(feed({ files: [] }))).toBe("");
  // Scheduling is an API, not a folder: its line says nothing about files rather than "no files".
  expect(describeFeed(feed({ connector: "Scheduling", records: 17, files: [], lastDelaySeconds: 4 }))).toBe(
    "17 records; last heard 30 Nov, 19:12 UTC, 4 s from the store to the cloud.",
  );
});

it.each([[0.4, "under a second"], [42.4, "42 s"], [600, "10 minutes"], [10_800, "3 hours"], [604_800, "7 days"], [-1, "?"], [NaN, "?"]])(
  "says a store-to-cloud time of %s s as %s", (seconds, said) => expect(delay(seconds)).toBe(said),
);

it("lists nothing when all is well, and every problem when not: rows by reason, refusals, dead letters", () => {
  expect(problems(healthy)).toEqual([]);
  expect(problems({
    ...healthy, quarantinedRows: 3, resolved: 1, deadLettered: 2,
    reasons: [{ reason: "malformed quoting", rows: 2, lastSource: "pos_bad.csv", lastRow: 9 }, { reason: "'Quantity' is zero", rows: 1, lastSource: "pos_0730.csv", lastRow: null }],
    rejected: [{ reason: "not JSON", messages: 1 }],
  })).toEqual([
    "3 rows set aside, 1 resolved later:",
    "2 × malformed quoting (latest: pos_bad.csv, row 9)",
    "1 × 'Quantity' is zero (latest: pos_0730.csv)",
    "1 message the cloud refused: not JSON",
    "2 events the agent gave up sending",
  ]);
});
