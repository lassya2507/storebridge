# 016 — The store dashboard: a reader-only server, the store from a cookie, a database notice to push

- **Date:** 2026-11-30
- **Status:** accepted 2026-12-01: decisions 1–6 agreed before any code (2026-11-30), then built in
  slices (item 6): a1 the API and the store check (1, 2, 3, 5); a2 the live notice and the hub (4);
  a3 the page (3, 6); a4 Compose, the demo and a real browser (7); b the cooler chart (8); c1 data
  health and c2 events waiting at the store (9, ADR 018); d sales per half hour (10). All built
  2026-11-30 to 2026-12-01; measured in PROGRESS.md.

## Context

Item 6 is what a store's staff look at: alerts they must act on, each cooler against its limit,
whether the data is flowing, and sales. Its constraints:

- One store's data must never reach another store's page: broken object-level authorization
  (BOLA), the first risk in OWASP's API Top 10 (2023).
- The consumer's login reads every store (ADR 013); only `storebridge_reader` is held to one.
- A new alert must appear without a refresh, and a missed update must never lose an alert.
- Sign-in (Microsoft Entra ID) is a Should item, so the store has to be chosen some other way first.
- Docker has 3.8 GiB on the development Mac for every container.

## Decision

1. **Its own container, `CloudService serve`, from the same image:** the API, the live hub and the
   page. It logs in as `storebridge_reader` and refuses at startup to run as any other role. The
   consumer keeps the ingest login and still has no port.
2. **The store comes from a session cookie, never from the address.** Until sign-in, each store has
   a random access key (in `.env`). `POST /api/session` compares it in constant time and sets an
   encrypted cookie that holds only the store ID: `HttpOnly`, `SameSite=Strict`, 8 hours, and
   `Secure` with the `__Host-` prefix everywhere but the local demo. Every URL under
   `/api/stores/{storeId}` passes one check: the store must be the cookie's, or the answer is 404.
   Each query then runs under RLS for the cookie's store and has no `WHERE store_id` of its own:
   PostgreSQL adds it. The keys that encrypt the cookie live in a folder that must be set (a
   volume in Compose; Blob Storage and Key Vault in Azure), so a restart keeps everyone signed in.
3. **One origin.** The page, the API and the hub share one address, so the server sends no CORS
   headers at all; a request whose `Origin` names another site gets 403 (a WebSocket is not held
   back by the same-origin rule); a Content Security Policy, `nosniff`, `Cache-Control: no-store` on
   the API; no source maps.
4. **Live updates are a notice, then a read.** The consumer calls `pg_notify` inside the
   transaction that stores a batch or raises alerts; PostgreSQL delivers it only on commit. The
   notice is `alerts STORE-001`: a panel and a store, no data. The dashboard listens on one
   connection of its own that never opens a transaction, rings that store's hub connections at
   once, then at most once a second, and after every reconnect rings every page. The page re-reads
   the panel through the API. On connect and reconnect the page reads the store's newest 200 alerts
   and merges them by the alert's key; only keys it has not seen show as new. The hub needs a
   session, takes its store from the cookie, has no method a page can call, uses WebSockets only,
   shares the API's rate limit and closes when the session ends.
5. **Rate limits** (assumptions, in configuration): 5 sign-in tries and 120 API requests a minute
   per client address; 429 beyond them. A request body over 16 KiB is refused (413): a sign-in is
   about 60 bytes, and Kestrel would otherwise take 30 MB a request.
6. **Front end:** React 19, TypeScript 6, Vite 8, Microsoft's SignalR client; Vitest with Testing
   Library; Playwright for one real-browser check. npm packages: exact versions, a committed lock
   file, `npm ci`, and the newest release at least 7 days old that fits the rest, unless a fix we
   need is newer (the reason written down). The lock is made with `npm install --before=<7 days
   ago>`, so every indirect package keeps the rule too, and no package's install script runs
   (`ignore-scripts`). The page lives in `src/dashboard-web/`, builds into the service's wwwroot,
   and `serve` serves it from the folder in `PageFolder`: index.html never cached, its hashed
   scripts for a year, never a source map. The list shown is always the server's newest alerts; the
   page remembers only which keys it has seen, to mark what arrived while it was open as new. Times
   are shown in UTC until stores carry their time zone.

7. **In Compose** (a4): `dashboard`, from the cloud image, whose Node stage builds the page from the
   lock file; hardened like the other services, 256 MiB, the cookie keys on a volume, the only
   published port (127.0.0.1:8080). `compose.demo.yaml` adds the replayer (ADR 017) for the live
   demo. `tools/demo_check.py` runs that demo in Google Chrome through Playwright, in CI too: the
   browser's own refusals under the policy, the hub's WebSocket and the time from evidence written
   to alert on screen are measured in a real browser, which jsdom cannot do.

8. **The cooler chart** (slice b): `GET /api/stores/{storeId}/coolers` returns each cooler in
   five-minute buckets, the lowest and highest air temperature and whether a defrost was reported,
   over the 24 hours up to the store's latest reading (the store's clock, as the rules use), with
   the cooler rule's limit. The page draws it as plain SVG, with a sentence above each chart saying
   the same in words; warm alerts are marked from the alert list it already has. The consumer sends
   `events STORE-001` in the transaction that stores a batch; the chart re-reads on it.

9. **Data health** (slice c1): `GET /api/stores/{storeId}/health`, the last 24 hours of the cloud's
   clock: per feed, its records, its files by outcome (files and reads: a growing log is read
   again), when the cloud last heard from it and how long that event took from the agent to the
   cloud; the rows set aside by reason (the ten most common, each cut to 200 characters, with the
   latest file and row, never the row's content); the messages the cloud refused; the agent's dead
   letters. Times are shown as times, never as "ago", so a page left open never looks fresher than
   it is. Events waiting at the store (slice c2): the agent's latest status (ADR 018), and "Not heard
   from the store's agent since …" once it is three of its intervals late; the panel is read again
   every 30 s, since a quiet agent rings nothing.

10. **Sales per half hour** (slice d): `GET /api/stores/{storeId}/sales` returns the store's latest
    trading day (the day of its latest sale, by its own clock), per half hour of that clock (the till
    exports' cadence): what receipts sold (quantity times unit price; a returned line counts against
    its receipt), what cancellations reversed, and how many receipts. Sales go by when they happened,
    so sales that arrive late after an outage fill their own half hour instead of looking like a rush
    when they land. Only lines the agent accepted are events, so rows set aside never count, and the
    cloud keeps each sale once, so a resent file adds nothing. Amounts are exact (PostgreSQL
    `numeric`, C# `decimal`), in the deployment's `Currency` (GBP unless set). The store's
    `StoreTimeZone`, `Opens` and `Closes` (Europe/London, 07:00 and 22:00 unless set: the simulator's
    hours, an assumption) say when it trades: a stretch with no sales is named only while it was open,
    the day's first export included ("No sales arrived for 18:30–19:00 UTC" is the missing export),
    and the night it was closed never is. Sales outside the hours still count, and widen the chart.
    The page draws bars, with a sentence above; re-read on an `events` ring.
11. **A new alert pops up** (Dec 3): an alert that arrives while the page is open also shows in a
    corner, newest first, at most three (the rest counted), until it is dismissed (which marks it
    seen) or all are marked seen; no timer, since an alarm should not vanish unread. The tab's title
    counts the new ones, `(2) STORE-001 · StoreBridge`, so a page in a background tab still says so.
    The corner is a live region (`aria-live="polite"`), there before anything pops up, so a screen
    reader announces each one. What counts as an alert stays the rules' call (ADR 014).

## Alternatives considered

- **Pop-ups that close by themselves after a few seconds:** a manager who looked away misses the
  alarm. **The browser's own notifications** (the Notification API): shown outside the page, but need
  a permission prompt, and a back-office PC's settings may block them; the in-page pop-up needs
  nothing. **An LLM deciding when to interrupt:** neither predictable nor scored; the rules are both.

- **The API in the consumer's process:** the process with the open port would hold the password
  that sees every store; one wrong data source in a handler would get past RLS.
- **Sales totalled by when they arrived** (simpler: no event time needed): after an outage the
  backlog lands at once and looks like a rush. **A half hour with no sales drawn as zero:** hides
  a missing export behind a quiet half hour. **The last 24 hours, or a shorter window, with no
  opening hours:** a window that spans a closed night names the night as missing sales, and a
  shorter one still spans it in the morning; its total mixes two days' takings.
- **The store taken from the URL and trusted:** that is BOLA. **A JSON Web Token in
  `localStorage`:** any script in the page can read it, and SignalR's browser client puts tokens
  in the WebSocket URL, where logs keep them. **One store per deployment:** no cross-store check to
  test, and 500 deployments for 500 stores.
- **Separate origins with a CORS allow-list:** cookies would need `SameSite=None` and credentialed
  CORS. **nginx in front:** one more container to harden for a few hundred KB of files.
- **The alert itself sent over the hub:** a second read path, with its own store check and tests.
  **The store in the hub's URL, checked like the API's:** the hub carries no data, so the cookie's
  store is enough and there is nothing to compare. **SignalR's fallbacks (Server-Sent Events, long
  polling):** a proxy that blocks WebSockets would need them; one transport is one path to test,
  and turning one on is a setting.
  **Only alerts after a time cursor:** transactions commit out of order, so a cursor can skip an
  alert for good. **Polling:** the reader sees one store per transaction, so one query per store
  every few seconds, changed or not. **A Kafka topic for alerts:** a topic and a consumer group for
  a few rows a day.
- **Every reading on the chart:** 1,440 points a cooler a day, five times the data for nothing a
  manager can see on a phone. **An average per bucket:** smooths away the spike that matters.
  **A chart library (Recharts, Chart.js):** packages to audit and, for some, inline styles the policy
  refuses; the chart is a line, bars, a dashed limit and shaded spans.
- **Playwright's own Chromium:** another 150–300 MB to download on the development Mac and on every
  CI run; the Google Chrome both already have (158 on each) is what store PCs run. **The demo's
  checks in docker_check.py:** that run needs the whole day at once; the demo needs it over time.
- **TypeScript 7** (the new native compiler): typescript-eslint 8.74.0 supports TypeScript below
  6.1 only, and its React hooks rules catch the stale-subscription bugs a live page invites.

## Why (the short version)

The server that faces the browser holds only the login PostgreSQL restricts to one store, and it
takes the store from the cookie, never the address. When something changes, PostgreSQL rings a
bell for that store, and the page asks for what changed through the same checked path. A missed
ring costs a delay, never an alert.

## Real-life example

A hotel key card: the desk checks you once and codes the card for one room, and every door reads
the card, not what you say. A restaurant pager: it carries no food; the counter checks your ticket.
GitHub answers 404, not 403, for a private repository you cannot see.

## Consequences

**Found while building a1:** told to keep the cookie's keys in memory, ASP.NET Core still saved
one at startup, to `~/.aspnet/DataProtection-Keys` on the development Mac (the first test run
wrote it; removed). Hence the required folder.

**Found while building a3:** the React hooks linter (eslint-plugin-react-hooks 7) rejects a read
started in an effect whose state changes could run synchronously; the page sets state only in the
request's callbacks. Two answers in flight can arrive out of order, so each read is numbered and
an older answer is dropped (a test and a planted bug, D1). Tests run in a non-UTC zone
(Asia/Kolkata), or a page showing the machine's own zone would pass on CI's UTC machines.

**Found while building b:** the chart component `Coolers.tsx` and its data `coolers.ts` differed only
in case; macOS's file system ignores case, so an import opened the wrong file (it would have passed
on CI's Linux): renamed `CoolerCharts.tsx`. CI found a flaky a2 test: "listening" was taken from an
idle connection, which a connection also is for a moment after it opens, before its LISTEN; the
test now waits for the LISTEN itself (`pg_stat_activity.query`).

**Found while building a2:** SignalR ends a connection whose session has expired by checking the
real clock (`DateTimeOffset.UtcNow` in ASP.NET Core 10.0.15's `HttpConnectionManager`), not the
`TimeProvider` the cookie uses, so its test signs in on a clock set so the session really ends
3 seconds later.

**Measured:**

- Versions, 2026-11-30 about 01:35 EST, from the npm registry, nodejs.org and NuGet: React 19.3.1,
  @microsoft/signalr 11.0.0 (Microsoft: "Any supported client can safely connect to any supported
  server"), Vite 8.3.8 (8.4.0 was 4 days old), TypeScript 6.0.3 (typescript-eslint 8.74.0's peer
  range is `>=4.8.4 <6.1.0`), Vitest 5.1.1 (5.1.2 was 5 days old), Node 26.13.1 (LTS since
  2026-10-28); for the tests, Microsoft.AspNetCore.TestHost 10.0.15 (published 2026-11-10).
- a1 (2026-11-30): 17 tests in `DashboardTests`, against the pinned PostgreSQL; `dotnet test`
  293/293 (02:25 EST). `python3 -I tools/mutate.py "$PWD" cloud-dashboard cloud-store-reader
  cloud-schema-alerts cloud-schema-code` (02:20–02:24 EST): 30 bugs, 30 caught, among them the
  address's store read (W2, BOLA), the cookie readable by script (W8), a restart signing everyone
  out (W17), a read with no store set (R1) and the reader seeing every store's alerts (S7).
- a2 (2026-11-30): 19 more tests (`DashboardTests.Live`, `ChangesTests`, one in `AlertRulesTests`);
  `dotnet test` 312/312 (12:08 EST). `python3 -I tools/mutate.py "$PWD" cloud-changes cloud-hub
  cloud-listener cloud-rules cloud-dashboard` (11:50–12:08 EST): 58 bugs, all caught after one test
  was added, among them a notice ringing every store (L3), a listener holding a transaction (L5), no
  ring after a reconnect (L1), any origin accepted (W22) and a connection outliving its session (W25).
  SignalR's .NET client 10.0.15 (NuGet, published 2026-11-10, the server's own release).
- a3 (2026-11-30): versions picked at 18:42 UTC from the npm registry, cutoff 7 days before;
  `npm install --before=2026-11-23T18:40:00Z`: 231 packages, 0 vulnerabilities; every one of the
  262 lock entries checked against the registry: the newest published 2026-11-23T17:10:05Z
  (@typescript-eslint/parser 8.74.0). The build: 3 files, 286.6 KiB (the script 87 KB gzipped).
  Vitest 45 tests; `python3 -I tools/mutate.py "$PWD" page-alerts page-dashboard page-signin
  page-api page-live page-build page-check` (13:54:21–13:55:37 EST): 27 bugs, 27 caught.
- a4 (2026-11-30): `python3 -I tools/docker_check.py "$PWD"` (14:39:26–14:43:57 EST): 27/27, the
  dashboard's included: logged in as the reader only; the page under its policy; another store 404,
  a foreign Origin 403, a 100 KB body 413; a session kept across a restart; 40 MiB after the day,
  peak 73 MiB. `python3 -I tools/demo_check.py "$PWD"` (14:45:52–14:48:45 EST, replay 300x, 5 s
  tick): 5/5 in Google Chrome 158: no violation under the policy (0 events, 0 console messages); one
  WebSocket to the hub, 2 rings, no polling; both alerts appeared while the page was open, the warm
  cooler 64.5 s and the missing export 138.3 s after it went live; **4.4 s from the replayer writing
  the reading that raised the warm-cooler alert to the alert on screen** (Docker's log time and the
  browser's, one machine's clock); dashboard 41.7 MiB, peak 48 MiB. Again on the final code
  (15:01:51–15:04:36 EST): 5/5, **4.0 s**, peak 52 MiB. A policy refusing the stylesheet (X1,
  `python3 -I tools/mutate.py "$PWD" demo-policy`, 14:49–14:52 EST) failed the check, as it must.
- b (2026-11-30, 18:33–19:05 EST): the coolers answer for the real day: 2 coolers × 288 buckets in
  **45,144 bytes** (docker_check); 36,090 bytes mid-replay (demo_check). In Chrome the chart drew 230
  points and said "COOLER-01: latest 1.9 °C; highest 17.2 °C at 13:35 UTC; at or above 5 °C in 49
  five-minute blocks; 3 defrosts.", with no policy violation; 40 rings over the one WebSocket; 3.9 s
  evidence to screen. 45 planted bugs (page-latest, page-coolers, page-dashboard, page-api,
  cloud-store, cloud-store-reader, cloud-changes) and cloud-dashboard's 31, all caught.
- The one exception to the 7-day rule so far (2026-12-01): `cross-spawn` 7.0.6 → 7.1.2, used only
  by eslint while building, for GHSA-ghv9-86vm-4v8m (critical, Windows only), which fails CI's
  `npm audit --audit-level=low`. 7.1.2 was 3 days old (published 2026-11-29 03:57 UTC). Checked
  first: a GitHub-reviewed advisory with a CVE, the same npm publisher as 7.0.6, the lock's hash
  equal to the registry's (`npm view cross-spawn@7.1.2 dist.integrity`). It meets the rule from
  2026-12-06.
- The second (2026-12-05): `minimatch` 11.0.9 → 11.0.10, used only by eslint while linting, for
  GHSA-3924-r96c-gp9w (low; published 2026-12-04), which failed `npm audit --audit-level=low`.
  11.0.10 was 5 days old (published 2026-11-30 19:39 UTC); only it changed in the lock
  (`npm update minimatch --before=2026-12-01T00:00:00Z`). Same checks as above: reviewed, with a
  CVE; both versions published by the project's GitHub Actions; the lock's hash equal to the
  registry's. It meets the rule from 2026-12-07.
- The size of an alerts answer: **617 bytes** for the real day's two alerts, what has happened
  since included (docker_check, 2026-12-02 16:07–16:12 EST; 529 before it); 616 and 617 in two
  demo runs. At the cap of 200 alerts that is about 62 KB (arithmetic, not measured).

**Known limits:**

- Any role that can log in may send a notice (PostgreSQL has no privilege for NOTIFY). It carries
  no data and only makes a store's page re-read its own rows; at most one push per store per
  second. Only our own services can reach the database.
- If PostgreSQL's notice queue (8 GB) fills, "transactions calling NOTIFY will fail at commit"
  (PostgreSQL 18 docs). It fills only while a listening session sits in a transaction, which the
  listener never opens; the dashboard reports `pg_notification_queue_usage()`.
- LISTEN needs a direct connection. In Azure that is port 5432, not the built-in PgBouncer on 6432
  (optional, transaction mode by default, per Microsoft's page). Running the listener's test against
  an Azure server is part of the Azure deployment.
- Signing out deletes the browser's cookie; a copied cookie stays valid until it expires. A
  server-side session store would end it at once.
- The cookie's keys are stored unencrypted in their folder ("No XML encryptor configured"):
  readable only by the container's user locally; Key Vault encrypts them in Azure.
- An alert's `detail` is PostgreSQL's JSON, written out as it came, so `<` in it is not escaped.
  What keeps it from running: `application/json`, `nosniff`, and the page showing it as text (a
  test renders a hostile alert and finds no element made from it; the linter refuses
  `dangerouslySetInnerHTML`).
- "New" lives in the open page only: a reload, or another manager's screen, starts from nothing new.
  Marking alerts handled for everyone is a write, and waits for sign-in and roles.
- Rate limits count per client address; behind a proxy, every client shares one unless forwarded
  headers are trusted.
- The health panel scans the store's recent events by `received_at`, which has no index: fine for a
  store-day (about 12,000 events); an index on `(store_id, received_at)` is the first change at scale.
- The local demo is plain HTTP on 127.0.0.1, so its cookie has no `Secure` flag; TLS and the
  `__Host-` cookie come with the Azure deployment. A fresh demo needs `down -v`: the agent remembers
  the files it read, and a replayed day with the same bytes is a duplicate.
- The `Origin` check compares with the request's `Host`. A proxy that rewrites `Host` makes every
  browser request fail with 403 (closed, not open), so the deployment must pass it through.
- A notice that comes while the listener is reconnecting is lost; the ring after the reconnect makes
  every page re-read, so it costs a delay, never an alert. A link that dies without a word is found
  by the 30-second check, so the delay can reach about a minute.

- The currency, time zone and opening hours are one per deployment: the cloud has no list of
  stores yet, so a chain whose stores keep different hours needs one per store (with sign-in and
  roles). Hours past midnight (07:00 to 02:00) are refused at start; a store open all night is
  00:00 to 24:00: supporting later hours means a trading day with its own cutoff (say 05:00), as
  till systems end their day. The time zone must match the agent's `StoreTimeZone`: the agent says
  its own in each status (ADR 018), and the data-health panel says when they differ.

**At 500 stores:** every dashboard replica listens, so PostgreSQL fans each notice out with no
backplane; a notice costs one indexed read per open page of that store.
