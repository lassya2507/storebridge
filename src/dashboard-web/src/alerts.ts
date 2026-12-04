// What an alert means, in plain words, and which alerts are new. No React here: plain functions,
// tested on their own (alerts.test.ts).

/** One alert as `GET /api/stores/{store}/alerts` returns it (ADR 016). */
export interface Alert {
  rule: string;
  assetId: string;
  evidenceFrom: string; // ISO time: the first warm reading, the slot the file was due, or when the file came
  raisedAt: string; // ISO time: the store's time when the rule fired
  severity: string;
  detail: unknown; // JSON from the database: untrusted, every field checked before use
  createdAt: string; // ISO time: when the cloud stored it
  since?: unknown; // what the events show happened after it, or null: untrusted, every field checked before use
}

/** What the page shows for one alert. Every string is shown as text, never as markup; an empty one is not shown. */
export interface Described {
  title: string;
  detail: string;
  check: string;
  since: string; // what has happened since, from the events (the alert itself never changes)
}

/** An alert's identity, as the database's key: the same alert read twice has the same key. */
export function keyOf(a: Alert): string {
  return JSON.stringify([a.rule, a.assetId, a.evidenceFrom]); // quoted, so no two different alerts join to one key
}

const timeFormat = new Intl.DateTimeFormat("en-GB", { timeZone: "UTC", hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
const dayFormat = new Intl.DateTimeFormat("en-GB", { timeZone: "UTC", day: "numeric", month: "short" });

/** "12:49" in UTC; "?" for anything that is not a time. Stores' own time zones come later. */
export function utcTime(iso: string): string {
  const t = new Date(iso);
  return Number.isNaN(t.getTime()) ? "?" : timeFormat.format(t);
}

/** "23 Nov, 12:49 UTC". */
export function utcDayTime(iso: string): string {
  const t = new Date(iso);
  return Number.isNaN(t.getTime()) ? "?" : `${dayFormat.format(t)}, ${timeFormat.format(t)} UTC`;
}

function field(detail: unknown, name: string): unknown {
  return typeof detail === "object" && detail !== null && !Array.isArray(detail) ? (detail as Record<string, unknown>)[name] : undefined;
}

function num(detail: unknown, name: string): string {
  const v = field(detail, name);
  return typeof v === "number" && Number.isFinite(v) ? String(v) : "?";
}

function text(detail: unknown, name: string): string {
  const v = field(detail, name);
  return typeof v === "string" ? v : "?";
}

// What the agent did with a file it could not read (EdgeAgent FileOutcome), and what to check.
const NOT_READ: Record<string, [why: string, check: string]> = {
  Rejected: [
    "The agent rejected the whole file, for example because a column it reads is missing, as after a till update.",
    "Ask store IT to add the new column name to the agent's column map and restart the agent: it then reads this file " +
      "again by itself, so the till need not export it again.",
  ],
  TooLarge: ["It is over the agent's size limit, so it was not opened.", "Check why the export is so large; the limit is a setting per store."],
  Refused: ["It is a link, or a file the agent may not open, so it was not opened.", "Check it is a plain file in the folder the agent reads."],
  Empty: ["It is empty (zero bytes).", "Check that the till's export ran to the end."],
};

/**
 * An alert in plain words with what to check, and what has happened since (the server reads it from the
 * events: ADR 014 keeps alerts unchanged). Once a file has come or been read, nothing is left to check.
 * A rule this page does not know is shown by name.
 */
export function describe(a: Alert): Described {
  const what = text(a.since, "what");
  const at = text(a.since, "at");
  switch (a.rule) {
    case "cooler_warm":
      return {
        title: `${a.assetId} has been at or above ${num(a.detail, "limit_c")} °C for ${num(a.detail, "minutes")} minutes`,
        detail: `Warm since ${utcTime(a.evidenceFrom)} UTC; the alert fired at ${utcTime(a.raisedAt)} UTC.`,
        check:
          "Check the door is shut and the unit is running. Check the food with a probe thermometer and follow the " +
          "store's food-safety procedure. Call refrigeration service if it does not come back down.",
        since: what === "cooled" ? `Back below ${num(a.detail, "limit_c")} °C at ${utcTime(at)} UTC (${num(a.since, "value_c")} °C).` : "",
      };
    case "missing_export": {
      const arrived = what === "arrived";
      const read = arrived && text(a.since, "outcome") === "Processed";
      return {
        title: `The till's ${utcTime(a.evidenceFrom)} export did not arrive`,
        detail: `${text(a.detail, "file")} was due at ${utcTime(a.evidenceFrom)} UTC; ${num(a.detail, "grace_minutes")} minutes' grace have passed.`,
        check: read
          ? ""
          : "Check the till PC is on, that its export ran, and that it can reach the folder the agent reads. That half " +
            "hour's sales are not in the cloud until the file arrives.",
        since: read
          ? `It arrived ${utcDayTime(at)}; its ${num(a.since, "rows")} rows are in the cloud.`
          : arrived ? `It arrived ${utcDayTime(at)} but was not read: see the alert for that file.` : "",
      };
    }
    case "file_not_read": {
      const outcome = text(a.detail, "outcome");
      const [why, check] = NOT_READ[outcome] ?? [`The agent recorded it as ${outcome}.`, "Check the file and the agent's log."];
      const reason = field(a.detail, "reason");
      const said = typeof reason === "string" && reason !== "" ? ` The agent's reason: ${reason}.` : "";
      const read = what === "read";
      return {
        title: `${a.assetId} arrived but was not read`,
        detail: `${why}${said}${read ? "" : " None of its rows are in the cloud."}`,
        check: read ? "" : check,
        since: read ? `Read ${utcDayTime(at)}: ${num(a.since, "rows")} rows stored.` : "",
      };
    }
    case "rows_quarantined": {
      const rows = num(a.since, "rows");
      return {
        title: `${num(a.detail, "quarantined")} rows in ${a.assetId} were set aside`,
        detail: `${num(a.detail, "lines")} rows were stored. The rows set aside are kept with the reason, not lost.`,
        check: "Look at why the rows were set aside, then fix the till's export if they keep coming.",
        since: what === "completed" ? `${rows} cut-off ${rows === "1" ? "row" : "rows"} completed by a later read and stored ${utcDayTime(at)}.` : "",
      };
    }
    default:
      return { title: `${a.rule}: ${a.assetId}`, detail: "", check: "", since: "" };
  }
}

/**
 * Which alerts are new. `known` is every key read so far (null before the first read: what is
 * there when the page opens is not new); `fresh` holds the new ones not yet marked as seen.
 */
export function arrive(got: readonly Alert[], known: ReadonlySet<string> | null, fresh: ReadonlySet<string>) {
  const nextKnown = new Set(known ?? []);
  const nextFresh = new Set(fresh);
  for (const a of got) {
    const key = keyOf(a);
    if (!nextKnown.has(key)) {
      nextKnown.add(key);
      if (known !== null) nextFresh.add(key);
    }
  }
  return { known: nextKnown, fresh: nextFresh };
}

/** At most this many pop-ups at once; the rest are counted. */
export const POP_UPS = 3;

/**
 * The new alerts to pop up: those in `fresh` (arrived while the page was open, not yet seen), in the
 * server's order (newest first), at most `max`; `more` counts the new ones not popped up.
 */
export function popUps(got: readonly Alert[], fresh: ReadonlySet<string>, max = POP_UPS) {
  const all = got.filter((a) => fresh.has(keyOf(a)));
  return { shown: all.slice(0, max), more: Math.max(0, all.length - max) };
}

/** The tab's title: the count of new alerts first, so it shows on a tab in the background. */
export function pageTitle(store: string, fresh: number): string {
  return fresh > 0 ? `(${fresh}) ${store} · StoreBridge` : `${store} · StoreBridge`;
}
