# 016 — The store dashboard: a reader-only server, the store from a cookie, a database notice to push

- **Date:** 2026-11-30
- **Status:** proposed 2026-11-30, decisions agreed before any code; built in slices (item 6): a1 the
  API and the store check (decisions 1, 2, 3, 5), a2 the live notice and the hub (4; built
  2026-11-30 for alerts; the stored batch's notice comes with slice b, the first panel that reads
  events), a3 the page (3, 6; built 2026-11-30), a4 Compose and the real run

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
   per client address; 429 beyond them.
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

## Alternatives considered

- **The API in the consumer's process:** the process with the open port would hold the password
  that sees every store; one wrong data source in a handler would get past RLS.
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
- Not measured yet: the page in a real browser under this policy, its WebSocket included (a4,
  Playwright).
- The size of an alerts answer: [fill in in a4, from the real run's alerts].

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
- The `Origin` check compares with the request's `Host`. A proxy that rewrites `Host` makes every
  browser request fail with 403 (closed, not open), so the deployment must pass it through.
- A notice that comes while the listener is reconnecting is lost; the ring after the reconnect makes
  every page re-read, so it costs a delay, never an alert. A link that dies without a word is found
  by the 30-second check, so the delay can reach about a minute.

**At 500 stores:** every dashboard replica listens, so PostgreSQL fans each notice out with no
backplane; a notice costs one indexed read per open page of that store.
