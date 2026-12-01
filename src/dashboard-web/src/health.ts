// The data-health panel in plain words: what reached the cloud from each feed, and what did not.
import { utcDayTime } from "./alerts";

export interface FileOutcomes { outcome: string; files: number; reads: number }
export interface FeedHealth { connector: string; records: number; files: FileOutcomes[]; lastReceivedAt: string; lastDelaySeconds: number }
export interface QuarantineReason { reason: string; rows: number; lastSource: string; lastRow: number | null }
export interface RejectedReason { reason: string; messages: number }

/** GET /api/stores/{store}/health: the last 24 hours of the cloud's clock (ADR 016). */
export interface Health {
  now: string;
  feeds: FeedHealth[];
  quarantinedRows: number;
  resolved: number;
  reasons: QuarantineReason[];
  rejected: RejectedReason[];
  deadLettered: number;
}

const FEEDS: Record<string, string> = { POS: "Till exports", Cooler: "Cooler sensors", Scheduling: "Scheduling" };
const NOT_READ: Record<string, string> = { Rejected: "rejected", TooLarge: "too large", Refused: "refused", Empty: "empty" };

const plural = (n: number, one: string, many = `${one}s`) => `${n.toLocaleString("en-GB")} ${n === 1 ? one : many}`;

export function feedName(connector: string): string {
  return FEEDS[connector] ?? connector;
}

/** How long the latest event took from the store's agent to the cloud. */
export function delay(seconds: number): string {
  if (!Number.isFinite(seconds) || seconds < 0) return "?";
  if (seconds < 1) return "under a second";
  if (seconds < 120) return `${Math.round(seconds)} s`;
  if (seconds < 7_200) return `${Math.round(seconds / 60)} minutes`;
  if (seconds < 172_800) return `${Math.round(seconds / 3_600)} hours`;
  return `${Math.round(seconds / 86_400)} days`;
}

/** What became of a feed's files: read, duplicates, and each way a file was not read; "" for a feed with none (an API). */
export function files(feed: FeedHealth): string {
  const parts = feed.files.map(({ outcome, files: n, reads }) => {
    if (outcome === "Processed") return reads > n ? `${plural(n, "file")} read ${plural(reads, "time")}` : `${plural(n, "file")} read`;
    if (outcome === "Duplicate") return `${plural(n, "duplicate file")} not read again`;
    return `${plural(n, "file")} not read (${NOT_READ[outcome] ?? outcome})`;
  });
  return parts.join(", ");
}

/** One line per feed. */
export function describeFeed(feed: FeedHealth): string {
  const read = files(feed);
  return `${plural(feed.records, "record")}; ${read ? `${read}; ` : ""}last heard ${utcDayTime(feed.lastReceivedAt)}, ` +
    `${delay(feed.lastDelaySeconds)} from the store to the cloud.`;
}

/** The rows set aside, the messages refused and the events given up, each as a line; none if all is well. */
export function problems(h: Health): string[] {
  const lines: string[] = [];
  if (h.quarantinedRows > 0) {
    lines.push(`${plural(h.quarantinedRows, "row")} set aside` + (h.resolved > 0 ? `, ${h.resolved.toLocaleString("en-GB")} resolved later` : "") + ":");
    for (const r of h.reasons) {
      lines.push(`${r.rows.toLocaleString("en-GB")} × ${r.reason} (latest: ${r.lastSource}${r.lastRow === null ? "" : `, row ${r.lastRow}`})`);
    }
  }
  for (const r of h.rejected) lines.push(`${plural(r.messages, "message")} the cloud refused: ${r.reason}`);
  if (h.deadLettered > 0) lines.push(`${plural(h.deadLettered, "event")} the agent gave up sending`);
  return lines;
}
