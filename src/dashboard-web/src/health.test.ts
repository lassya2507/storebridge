import { expect, it } from "vitest";
import { delay, describeAgent, zoneMismatch, describeFeed, files, problems, type FeedHealth, type Health } from "./health";

const feed = (over: Partial<FeedHealth> = {}): FeedHealth => ({
  connector: "POS", records: 9214, lastReceivedAt: "2026-11-30T19:12:03Z", lastDelaySeconds: 0.8,
  files: [{ outcome: "Processed", files: 29, reads: 29 }], ...over,
});
const healthy: Health = {
  now: "2026-11-30T19:12:05Z", feeds: [feed()], quarantinedRows: 0, resolved: 0, reasons: [], rejected: [], deadLettered: 0,
  agent: { lastHeardAt: "2026-11-30T19:11:40Z", pending: 0, dead: 0, oldestStoredAt: null, everySeconds: 60, timeZone: "Europe/London", sameTimeZone: true },
  storeTimeZone: "Europe/London",
};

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

it("says what waits at the store, as the agent last said it", () => {
  expect(describeAgent(healthy)).toEqual({ text: "At the store: nothing waiting to be sent. The agent last reported 30 Nov, 19:11 UTC.", overdue: false });
  const backlog = { ...healthy, agent: { ...healthy.agent!, pending: 11, dead: 1, oldestStoredAt: "2026-11-30T19:05:00Z" } };
  expect(describeAgent(backlog).text).toBe(
    "At the store: 11 events waiting to be sent (the oldest stored 30 Nov, 19:05 UTC); 1 event given up. The agent last reported 30 Nov, 19:11 UTC.",
  );
});

it("says the agent has gone quiet once it is three of its intervals late, and what it last said", () => {
  const at = (now: string) => describeAgent({ ...healthy, now });
  expect(at("2026-11-30T19:14:40Z").overdue).toBe(false); // exactly 3 minutes: not yet
  const quiet = at("2026-11-30T19:14:41Z");
  expect(quiet.overdue).toBe(true);
  expect(quiet.text).toBe(
    "Not heard from the store's agent since 30 Nov, 19:11 UTC (it reports every 60 s): its link or the agent may be down; " +
      "what it reads meanwhile waits at the store. It last said: nothing waiting to be sent.",
  );
  expect(describeAgent({ ...healthy, agent: null })).toEqual({ text: "No word from the store's agent in the last 24 hours.", overdue: true });
});

it("says when the agent reads the till in another time zone than the dashboard's, and not when it is the same or unsaid", () => {
  const kolkata = { ...healthy, agent: { ...healthy.agent!, timeZone: "Asia/Kolkata", sameTimeZone: false } };
  expect(zoneMismatch(kolkata)).toBe(
    "The store's agent reads the till's times in Asia/Kolkata, but this dashboard is set to Europe/London, " +
      "so the sales panel's day and half hours are wrong. Set the dashboard's StoreTimeZone to the agent's.",
  );
  expect(zoneMismatch(healthy)).toBeNull();
  expect(zoneMismatch({ ...healthy, agent: { ...healthy.agent!, timeZone: null, sameTimeZone: null } })).toBeNull();
  expect(zoneMismatch({ ...healthy, agent: null })).toBeNull();
});
