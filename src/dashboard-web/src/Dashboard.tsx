import { useEffect, useRef, useState } from "react";
import { arrive, describe, keyOf, pageTitle, popUps, utcDayTime, type Alert } from "./alerts";
import type { Api } from "./api";
import { CoolerCharts } from "./CoolerCharts";
import { DataHealth } from "./DataHealth";
import type { Health } from "./health";
import type { Coolers as CoolersView } from "./coolers";
import { latest } from "./latest";
import { SalesChart } from "./SalesChart";
import type { Sales } from "./sales";
import type { Connect, LiveState } from "./live";

const LIVE_TEXT: Record<LiveState, string> = {
  connecting: "Connecting…",
  live: "Live",
  reconnecting: "Reconnecting…",
  offline: "Offline: showing what was last read",
};
const SEVERITIES = new Set(["critical", "warning", "info"]);
/** How often the health panel is read when nothing rings: an agent gone quiet shows within this. */
export const HEALTH_EVERY_MS = 30_000;

/**
 * One store's alerts, coolers, sales and data health, kept current: each read at once, then again on every ring for its
 * panel ("alerts", "events"; the alerts on both, as what has happened since an alert comes from the events) and after
 * every (re)connect (ADR 016, decision 4). The alert list is
 * always the server's newest alerts; the page only remembers which keys it has seen, to mark the
 * ones that arrived while it was open as new. A new alert also pops up in a corner until it is
 * dismissed or marked seen, and the tab's title counts the new ones.
 */
export function Dashboard({ store, api, connect, onSignedOut }: { store: string; api: Api; connect: Connect; onSignedOut: () => void }) {
  const [alerts, setAlerts] = useState<Alert[] | null>(null); // null until the first read
  const [fresh, setFresh] = useState<ReadonlySet<string>>(new Set());
  const [live, setLive] = useState<LiveState>("connecting");
  const [readAt, setReadAt] = useState<string | null>(null);
  const [failed, setFailed] = useState(false);
  const [coolers, setCoolers] = useState<CoolersView | null>(null);
  const [coolersFailed, setCoolersFailed] = useState(false);
  const [health, setHealth] = useState<Health | null>(null);
  const [healthFailed, setHealthFailed] = useState(false);
  const [sales, setSales] = useState<Sales | null>(null);
  const [salesFailed, setSalesFailed] = useState(false);
  const known = useRef<ReadonlySet<string> | null>(null);
  const freshNow = useRef<ReadonlySet<string>>(new Set());
  const signedOut = useRef(onSignedOut);
  useEffect(() => {
    signedOut.current = onSignedOut;
  });

  // One reader per panel, made with the connection: state changes only when an answer comes, and a
  // late, older one is dropped. Re-read on its panel's ring and after every (re)connect.
  useEffect(() => {
    const leave = () => signedOut.current();
    const readAlerts = latest(() => api.alerts(store), {
        show: (got) => {
          const next = arrive(got, known.current, freshNow.current);
          known.current = next.known;
          freshNow.current = next.fresh;
          setAlerts(got);
          setFresh(next.fresh);
          setReadAt(new Date().toISOString());
          setFailed(false);
        },
        failed: () => setFailed(true),
        signedOut: leave,
      });
    const readCoolers = latest(() => api.coolers(store), {
      show: (got) => {
        setCoolers(got);
        setCoolersFailed(false);
      },
      failed: () => setCoolersFailed(true),
      signedOut: leave,
    });
    const readHealth = latest(() => api.health(store), {
      show: (got) => {
        setHealth(got);
        setHealthFailed(false);
      },
      failed: () => setHealthFailed(true),
      signedOut: leave,
    });
    const readSales = latest(() => api.sales(store), {
      show: (got) => {
        setSales(got);
        setSalesFailed(false);
      },
      failed: () => setSalesFailed(true),
      signedOut: leave,
    });
    const readAll = () => {
      readAlerts();
      readCoolers();
      readSales();
      readHealth();
    };
    const connection = connect({
      changed: (panel) => {
        if (panel === "alerts") readAlerts();
        if (panel === "events") {
          readAlerts(); // what has happened since an alert is read from the events
          readCoolers();
          readSales();
          readHealth();
        }
      },
      connected: readAll,
      state: setLive,
    });
    readAll();
    // A quiet agent sends nothing that would ring this page, so the health is read again on a timer:
    // that is how "not heard since" shows.
    const timer = setInterval(readHealth, HEALTH_EVERY_MS);
    return () => {
      clearInterval(timer);
      void connection.stop();
    };
  }, [api, store, connect]);

  // The tab's title counts the new alerts, so a page left in a background tab still says so; the
  // page's own title comes back when the dashboard closes (signed out). This effect comes first, so
  // what it keeps is the title from before the count.
  useEffect(() => {
    const before = document.title;
    return () => {
      document.title = before;
    };
  }, []);
  useEffect(() => {
    document.title = pageTitle(store, fresh.size);
  }, [store, fresh]);

  // Cut off from the hub: has the session ended (8 hours, or signed out elsewhere)?
  useEffect(() => {
    if (live !== "reconnecting" && live !== "offline") return;
    let current = true;
    api.session().then(
      (s) => {
        if (current && s === null) signedOut.current();
      },
      () => {},
    );
    return () => {
      current = false;
    };
  }, [live, api]);

  function markSeen() {
    freshNow.current = new Set();
    setFresh(freshNow.current);
  }

  /** One alert seen: its pop-up closes and it is no longer marked new. */
  function seen(key: string) {
    const next = new Set(freshNow.current);
    next.delete(key);
    freshNow.current = next;
    setFresh(next);
  }

  async function signOut() {
    await api.signOut().catch(() => {});
    signedOut.current();
  }

  return (
    <div className="dashboard">
      <header>
        <h1>{store}</h1>
        <span className={`live live-${live}`} role="status">
          {LIVE_TEXT[live]}
        </span>
        <button type="button" onClick={signOut}>
          Sign out
        </button>
      </header>
      {/* Always there, empty or not: a screen reader announces what is added to a live region it already knows. */}
      <div className="pop-ups" aria-live="polite">
        {alerts !== null && <PopUps alerts={alerts} fresh={fresh} onSeen={seen} />}
      </div>
      <main>
        <section aria-labelledby="alerts-heading">
          <div className="section-head">
            <h2 id="alerts-heading">Alerts</h2>
            {fresh.size > 0 && (
              <button type="button" onClick={markSeen}>
                Mark {fresh.size} new as seen
              </button>
            )}
          </div>
          {failed && (
            <p role="alert" className="error">
              Could not read the alerts; showing what was last read.
            </p>
          )}
          {alerts === null ? (
            <p className="status">Reading…</p>
          ) : alerts.length === 0 ? (
            <p className="status">No alerts for this store.</p>
          ) : (
            <ul className="alerts">
              {alerts.map((a) => (
                <AlertItem key={keyOf(a)} alert={a} isNew={fresh.has(keyOf(a))} />
              ))}
            </ul>
          )}
        </section>
        <section aria-labelledby="coolers-heading">
          <h2 id="coolers-heading">Coolers, last 24 hours</h2>
          <p className="legend">Blue: each five minutes' lowest to highest; dashed red: the limit; grey: a defrost; pink: a warm alert.</p>
          {coolersFailed && (
            <p role="alert" className="error">
              Could not read the coolers; showing what was last read.
            </p>
          )}
          <CoolerCharts view={coolers} alerts={alerts ?? []} />
        </section>
        <section aria-labelledby="sales-heading">
          <h2 id="sales-heading">Sales per half hour, latest trading day</h2>
          <p className="legend">Green: each half hour's sales, by when they happened; grey: open, but no sales arrived; pale, dashed edge: closed. Hover a bar for its receipts.</p>
          {salesFailed && (
            <p role="alert" className="error">
              Could not read the sales; showing what was last read.
            </p>
          )}
          <SalesChart view={sales} />
        </section>
        <section aria-labelledby="health-heading">
          <h2 id="health-heading">Data health</h2>
          {healthFailed && (
            <p role="alert" className="error">
              Could not read the data health; showing what was last read.
            </p>
          )}
          <DataHealth health={health} />
        </section>
      </main>
      <footer>Times are in UTC.{readAt && ` Last read ${utcDayTime(readAt)}.`}</footer>
    </div>
  );
}

function severityClass(a: Alert): string {
  return `severity-${SEVERITIES.has(a.severity) ? a.severity : "other"}`;
}

/** The new alerts, popped up: no timer, since an alarm should not vanish unread. */
function PopUps({ alerts, fresh, onSeen }: { alerts: readonly Alert[]; fresh: ReadonlySet<string>; onSeen: (key: string) => void }) {
  const { shown, more } = popUps(alerts, fresh);
  return (
    <>
      {shown.map((a) => {
        const d = describe(a);
        return (
          <div key={keyOf(a)} className={`pop-up ${severityClass(a)}`}>
            <p className="pop-up-what">
              New alert: <span className="severity">{a.severity}</span>
            </p>
            <p className="pop-up-title">{d.title}</p>
            {d.detail && <p className="pop-up-detail">{d.detail}</p>}
            <button type="button" onClick={() => onSeen(keyOf(a))} aria-label={`Dismiss: ${d.title}`}>
              Dismiss
            </button>
          </div>
        );
      })}
      {more > 0 && (
        <p className="pop-up-more">
          {more} more new {more === 1 ? "alert" : "alerts"} in the list.
        </p>
      )}
    </>
  );
}

function AlertItem({ alert, isNew }: { alert: Alert; isNew: boolean }) {
  const d = describe(alert);
  return (
    <li className={`alert ${severityClass(alert)}`}>
      <div className="alert-head">
        <span className="severity">{alert.severity}</span>
        {isNew && <span className="new">New</span>}
        <h3>{d.title}</h3>
      </div>
      {d.detail && <p>{d.detail}</p>}
      {d.check && (
        <p className="check">
          <strong>What to check:</strong> {d.check}
        </p>
      )}
      {d.since && (
        <p className="since">
          <strong>Since then:</strong> {d.since}
        </p>
      )}
      <p className="when">Stored {utcDayTime(alert.createdAt)}</p>
    </li>
  );
}
