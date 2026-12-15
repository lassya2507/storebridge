# PROGRESS

One entry per session, newest first. Claude Code reads the "Next step" line at the start of each session.

**Next step:** no new features for now (decided Dec 3): polish and explain what exists. Next: the
one-page security sheet for a store's IT (`docs/security.md`) and a screenshot for the README.
Azure slice 2, the Store Ops Agent and a webhook connector come later. Also later: static group
membership (`group.instance.id`) would skip run 4b's ~30 s wait for the partitions (ADR 013;
Microsoft recommends it for Event Hubs, untested there), and making the two Event Hubs keys one
after the other would avoid the 429 retry the deployment showed on Dec 7. Before the next Azure run:
run 4b's wait for the partitions took 54.2 s through Event Hubs against its 60 s limit; give it
120 s there.

**Carried to the Azure deployment (Should tier):** run the dashboard's listener test against
Azure's PostgreSQL over a direct connection (port 5432, not the built-in PgBouncer on 6432). Azure's
server is standard PostgreSQL and no Microsoft page restricts LISTEN, but none says it is supported
either (ADR 016, known limits).

---

## Sat–Mon Dec 5–7, 2026 — every check once; Azure end to end; the repo made public

### Built

- **Run 4b times its two waits apart** (`tools/run_agent.py`): first until Kafka gives the restarted
  consumer its partitions, which waits for the killed one's session to time out (30 s), then the
  reading, given 60 s locally and 120 s through Event Hubs.
- **A session ends by deleting the Log Analytics workspace for good** (`--force`), then the group
  (ADRs 019, 020; the command in CLAUDE.md): a group's delete only soft-deletes the workspace.
- `minimatch` 11.0.9 → 11.0.10 for an advisory published Dec 4 (ADR 016's second exception).
  `Outbox.cs`: `Pending()`'s summary sat on `Waiting()`.
- **Ready to publish:** the README gains the problem, a diagram, the data the simulator is fitted
  from, and results as measured; CLAUDE.md's stack reasons now say why each part fits a store; the
  Nov 8 entry is filled from the planning notes and the first commits.
- **The public repo holds project content only:** CLAUDE.md keeps the project's rules (working
  preferences moved to the git-ignored `CLAUDE.local.md`); `docs/learning-notes.md` is now
  `docs/concepts.md`; the history rewritten with git-filter-repo 2.47.0 (earlier CLAUDE.md
  versions dropped, a few lines reworded). Every commit hash changed; those cited here are updated.

### Measured

- Dec 5 (EST), each check once on the laptop: Python tests 99/99 (01:03); the page 95/95, lint,
  the build without source maps, `npm audit` 0 after the fix (01:04); `dotnet test` 386/386
  (01:31–01:32); `dotnet list package --vulnerable` none. `run_agent.py "$PWD"` 47/47 (01:07–01:12);
  `docker_check.py` 30/30 (01:12–01:16); `eval_alerts.py held-out` all five targets met
  (01:16–01:20): 20 store-days, 46 incidents; warm coolers 20 of 20, recall 1.000 [0.839, 1.0],
  47.5 min to detect at the median; missing exports 26 of 26; no false alarms. `demo_check.py`
  11/11 (01:20–01:23).
- The live demo at 120× (Dec 5, 01:24–01:30 EST): the cooler alert (store time 12:49) appeared
  3 min 13 s after the start, the missing export (19:15) 6 min 21 s after.
- Azure (Dec 5): created in 5 min 2 s (01:32–01:37 EST), the workspace recovered with Dec 3's 394
  spans; `run_agent.py "$PWD" --event-hubs .env.azure` 30/42 (from 01:38), then 42/42 (01:44–01:49)
  with both event hubs made new, the trace of `pos_bad_quote.csv` found in Application Insights.
  Deleted 04:00–04:01 EST; `az group exists` false.
- `run_agent.py "$PWD"` (Dec 7, 19:16–19:21 EST): 47/47. Run 4b given its partitions 28.1 s after
  the restart, caught up 8.4 s later. 12,283 messages for 12,261 events: 22 repeats, 11 written by a
  paused Kafka after a SIGKILL and 11 after a SIGTERM, each sent again by the next agent.
- Azure (Dec 7): created from 20:43 EST; `run_agent.py "$PWD" --event-hubs .env.azure` (21:02–21:22 EST)
  41/42. Run 4b given its partitions 54.2 s after the restart, caught up 11.2 s later: through Event
  Hubs the wait is the long part, not the reading. All 12,217 messages in partition 0 (one store,
  keyed by store). The portal over the hour: 24.41k messages in, 26.97k out, 668 requests, 0 server
  errors. Cost analysis for the group: $0.12 for December, all Event Hubs (Log Analytics $0.00; that
  night's run not yet counted). Counted on Dec 15, from Cost Management's daily costs: $0.18 for
  December in all, about $0.06 for each of the three sessions, all Event Hubs, Log Analytics $0.00.
  Then the workspace deleted for good and the group: at 22:32 EST
  `az group exists --name rg-storebridge` printed false and no deleted workspace was kept.
- Before the push (Dec 7): `npm audit` 0; `dotnet list package --vulnerable` none. The whole history
  (35 commits: every line added, every message, author and path) scanned for personal identifiers
  and secrets: one author, GitHub's no-reply address; no email address, home path or real secret
  (the hits were test-only placeholders); no binary file; `.env`, `private/` and `CLAUDE.local.md`
  never committed.

### Learned

- A consumer killed with SIGKILL never leaves its group: Kafka gives its partitions to the next one
  only once the session times out. Locally that wait was 28.1 s of the 36.5 s catch-up; the reading
  took 8.4 s.
- Deleting a resource group soft-deletes its Log Analytics workspace for 14 days; the next create,
  with the same name, recovers it with its data.
- A fixed `npm audit` bar fails CI on a day nothing changed, when an advisory is published. That is
  the point: each one gets a decision written down.

### Broke and fixed

- The first Azure real run (Dec 5, 01:38 EST) passed 30 of 42: run 4b's 60 s ran out with about
  6,000 of 12,217 events stored, and the later checks failed with it. Event Hubs showed no
  throttled requests and no errors, and no .NET code had changed since Dec 3's 42 of 42. With both
  event hubs made new, the rerun passed 42 of 42, caught up in 57.7 s. Fixed by timing the wait for
  the partitions and the reading apart, and giving the reading 120 s through Event Hubs.
- Dec 7's Azure run failed its last check: no span reached Application Insights in 931 s. The
  exporter had kept 24 of run 5's spans on disk to retry (`$TMPDIR/Microsoft/AzureMonitor`), which
  it does only after a failure it can retry; sent by hand at about 21:40 EST, all 24 were accepted,
  as was a test event at 21:25. So ingestion failed during the run and recovered after; why is not
  known (no code had changed since Dec 5's pass). Runs 1–4's spans were not kept. Next Azure
  session: the exporter's own diagnostics on, and the run again.
- `npm audit --audit-level=low` would have failed CI's next push (the `minimatch` advisory); fixed
  before it did.
- The laptop's disk was 94% full (8.8 GB free) with 9 GB of swap on it: the probable cause of Dec
  3's kernel panic. `docker builder prune -f` freed 8.7 GB of build cache.

---

## Thu Dec 3, 2026 (night) — new alerts pop up; the tab's title counts them; a sanity check

### Built

- **Pop-ups for new alerts** (ADR 016, decision 11): an alert that arrives while the page is open
  shows in a corner (newest first, at most three, the rest counted) until dismissed or marked seen;
  the tab's title reads `(2) STORE-001 · StoreBridge`. One set of unseen keys drives both the pop-ups
  and the "New" marks. The corner is a polite live region.
- **Tests:** two page tests (pop up only what arrives, dismiss one and the others stay, at most
  three, event text as text, the title counted and restored on sign-out) and two for the logic.
  `demo_check.py` gains an eleventh check: in Chrome, each alert popped up and the title said `(2)`.
- **Sanity check:** CI green on the last three pushes; `npm audit` 0; no TODOs in code. Found: the
  GitHub repo is private; the README and the repo's description named webhooks, never built (README
  fixed); Dependabot alerts are off (CI's `npm audit` and `dotnet list package --vulnerable` still
  run). ADR 019 and 020's costs filled in from Cost Management: $0.06 in all for the Azure sessions.

### Measured

- `npm test` 95/95, `npm run lint` clean, `npm run build` (no source maps), `npm audit` 0 (23:11 EST).
- `python3 -I tools/mutate.py "$PWD" page-alerts page-dashboard` (23:08–23:11 EST): 41 bugs, 41
  caught; 11 of them new (U13–U17, D21–D26: a pop-up for what was there at opening, more than three,
  the oldest first, the title without its count or not restored, no live region, a pop-up's text as
  HTML, dismissing one dismissing all). D8 was rewritten for the shared severity class.

### Learned

- An alarm that closes itself can close unread: the pop-ups wait to be dismissed.
- A live region must exist before what it announces is added.

### Broke and fixed

- Two page tests found the export's title twice once it also popped up; they now wait for the
  list's heading by role.
- Not run tonight, on purpose: the container check, the demo in Chrome and the real run (Docker),
  with swap at 7.2 of 8 GB after the morning's kernel panic. CI runs all three on the push.

---

## Thu Dec 3, 2026 (overnight) — Azure slice 1: Event Hubs' Kafka endpoint; one trace per file, from the store to the alert

### Built

- **Azure from a template** (ADR 019): `infra/main.bicep` makes the resource group `rg-storebridge`;
  `infra/storebridge.bicep` makes Event Hubs Standard in North Central US (one throughput unit,
  auto-inflate off), the event hubs `store-events` and `store-events-replay`, a send-only key for the
  agent and a read-only key for the cloud, and Application Insights on a Log Analytics workspace
  (0.1 GB a day cap; ADR 020). `az` writes the keys into `.env.azure` (git-ignored, owner-only). A
  $10-a-month budget alert emails if a delete is forgotten.
- **Both services reach Event Hubs by settings alone:** TLS with a password (`$ConnectionString`),
  Microsoft's keep-alive, metadata and session settings, and the agent's ack timeout told to the
  broker (60 s for Event Hubs).
- **The real run against Event Hubs** (`--event-hubs .env.azure`): every run but run 3. What crossed is
  read back from the cloud's store, and run 4c restarts the cloud with the same group to show its
  offsets were kept.
- **Tracing** (ADR 020): one OpenTelemetry trace per file read and per page of shifts: `read file`,
  `read API page`, `send to Kafka` (agent); `store events`, `raise alert` (cloud). The trace travels
  in the data: the outbox's `events.trace` (migration 4), a `traceparent` header on each message, the
  cloud's `events.trace` and `alerts.trace` (schema 003, with CHECK constraints). The cloud accepts
  only a well-formed header. Spans leave a process only when `APPLICATIONINSIGHTS_CONNECTION_STRING`
  is set: every trace, and nothing but spans.
- Checks: the real run checks that every event in the outbox and the cloud, and every alert, is in its
  file's trace (47 locally); against Event Hubs it also finds a till file's whole trace in Application
  Insights (42). Planted bugs: TR1–TR24 in unit tests, RT1–RT2 (the real Kafka header) through the
  real run. Tests: `TracingTests` (agent), `TraceTests` (cloud).
- Docs: ADRs 019 and 020, learning notes, README, CLAUDE.md.

### Measured

- `run_agent.py --event-hubs` before tracing (01:36–01:41 EST): 38/38; locally (01:00–01:05 EST):
  44/44; `docker_check.py` (01:41–01:45 EST): 30/30, Kafka's peak 475 MiB. Deploy 4 min 57 s.
- `dotnet test` with tracing (02:07–02:08 EST): 385/385. Trace mutations: 24/24 caught (02:10–02:11
  EST); RT1 and RT2 caught by the real run (02:29–02:39 EST).
- `run_agent.py` (02:24–02:28 EST): 47/47; `--event-hubs` on new event hubs (02:40–02:47 EST): 42/42.
  The till file's trace in Azure: read 3.5 ms → send 1,713.5 ms → store 325.3 ms → alert 230.6 ms.
  394 spans, about 309 KB in the workspace; a span arrived a median of 88 s after it started (most
  within 155 s). Details in ADR 020.
- `docker_check.py` with tracing (03:09–03:13 EST): 30/30. Memory peaks: agent 102, Kafka 398,
  PostgreSQL 181, cloud 75, dashboard 55, scheduling API 28; 839 MiB together (887 MiB in the run
  before, which failed only on the schema version below).
- The resource group deleted at 03:00 EST; `az group exists --name rg-storebridge` said false. The
  workspace is soft-deleted for 14 days.

### Learned

- "Speaks Kafka" is not "is Kafka": Event Hubs closes Kafka's Java consumer and does not list
  consumer groups; both found by running it.
- When a state cannot be read, test the behaviour it causes (run 4c), and check the check can fail.
- Carry a trace in the data, not in memory: it survives restarts and crosses any broker.
- .NET writes the trace flags as `03` (sampled, and a random trace ID), not `01`.
- A fake Kafka never touches the real header; only the real run can catch a header bug.
- Application Insights blanks the sender's IP but keeps the city it maps to.

### Broke and fixed

- The real run's first trace check failed on all 12,261 events: it expected flags `01`. It now
  accepts any flags, as the cloud already did.
- The exporter's statistics option is internal (compile error); the documented variable is used.
- Two test expectations were wrong (a retry acknowledges 1, a batch stored 5); the code was right.
- `az monitor log-analytics query` installed a preview extension by itself; removed, `az rest` used.
- The first run 4c watched row counts, which cannot rise on a re-read; it watches the batch log line.
- **The Mac had a kernel panic at 02:57 EST** (watchdog timeout, "LOW swap space"): at that moment
  the browser held about 13 GB, Docker's VM 3.8 GB and the editor 3.6 GB, on 8 GB of RAM. Nothing was
  lost but scratch files. The container check ran after it, with the browser's tabs closed.
- The container check expected "Schema at version 2"; schema 003 made it 3. It now reads the version
  from the newest schema file, so a new file needs no change there.

---

## Wed Dec 2, 2026 — what has happened since each alert; the rules' time logged; stored events locked

### Built

- Each alert says what the events show happened since: the cooler back below its limit (when, and
  the reading), the missing export arrived (and whether it was read), the refused file read, the
  cut-off rows completed. Read from the events when the alerts are read (`StoreReader`, one
  `LEFT JOIN LATERAL`), so alerts stay add-only. The page shows it as "Since then:" and re-reads
  the alerts on every events ring.
- The refused-file advice now says what is true: map the column and restart the agent; it reads the
  file again by itself, so the till need not export it again.
- Each rules run logs how long it took and how many alerts were new, and each new alert on one line
  (rule, severity, store, asset, evidence from, raised at); a file's name is made printable first. A
  stop that cuts the rules off says so. Evidence for the 5 s limit (ADR 014).
- The outbox refuses, in the database, to change a stored event's key or content, or to delete one
  Kafka has not acknowledged (migration step 3, two triggers; ADR 011). The cloud's reader login is
  shown to be refused an `UPDATE` too.
- Removed `src/EdgeAgent/appsettings.Development.json` (it repeated the base settings).
- Checks: the real run checks every rules run's time and that each alert is logged once (44); the
  containers check "since" against the cooler's own file and add up the memory peaks (30); the
  demo in Chrome checks "since" appears live (10).
- Tests: "since" in the cloud (one test, eight alerts) and on the page (each rule, hostile values,
  the events ring); the rules' log; the triggers (each of the seven fixed columns, and the delete);
  the reader's `UPDATE`.
- Docs: the cross-spawn dates corrected (ADR 016, learning notes); ADRs 011, 014, 016; README:
  what is not built yet, the memory measured.

### Measured

- `dotnet test` (16:01–16:02 EST): 362/362. Page: 91/91, lint clean, build 301.3 KiB with no source
  maps, `npm audit` 0. `pytest sim/tests/`: 99/99.
- Mutations: page-dashboard and outbox (15:28–15:30 EST), all caught; page-alerts, cloud-store-reader,
  cloud-consumer, cloud-rules (15:31–15:56 EST), 85 caught, N13 did not compile (below);
  cloud-consumer again (15:57–16:00 EST), 13/13.
- `run_agent.py` (16:02–16:07 EST): 44/44. 82 rules runs in runs 4, 4b and 5: median 46 ms,
  longest 495 ms, against the 5 s a stop allows.
- `docker_check.py` (16:07–16:12 EST): 30/30. COOLER-01's alert (12:49 UTC) says back below 5 °C at
  14:17 UTC (4.84 °C), the first such reading in its file. Memory peaks: agent 100, Kafka 396,
  PostgreSQL 141, cloud 79, dashboard 54, scheduling API 40; 810 MiB together. Alerts answer 617 bytes.
- `demo_check.py` (16:17–16:20 EST): 10/10. "Since then" showed 19.4 s after the cooler alert and
  54.6 s before the next alert. With the events ring's re-read removed (16:20–16:23 EST), it failed.
- Sanity scan: 171 tracked files, no two identical (`git ls-files -z | xargs -0 shasum`); every test
  asserts something.

### Learned

- An alert records what the evidence showed when it was raised. What came after is a question for
  the events, asked at read time: nothing to update, so nothing to get out of step.
- A trigger guards the outbox against every code path, ours or a future one. Disk damage goes round
  it, so the sender's damage test drops it first.
- A planted bug that does not compile tests nothing: `catch … when (false)` is a compiler error.
- Every new alert re-reads the whole list, so a browser check for "since" must see it before the
  next alert, or it proves nothing about the events ring.

### Broke and fixed

- The page test expected two alert reads; an events ring now makes it three.
- The sender's damage test was refused by the new trigger; it now drops the trigger, as damage would.
- N13 (`when (false)`) did not compile; now `when (!stoppingToken.IsCancellationRequested)`.
- Four planted-bug patterns (U4, A10, A22, A23) no longer matched the code; updated.

---

## Tue Dec 1, 2026 (night) — Must tier done: the till's faults through the real run; why a file was not read; a stop finishes the rules

### Built

- Real run 2b and 2c (`tools/run_agent.py`, 43 checks): a till stalls mid-row past the agent's
  wait, then finishes the row; a till update renames `Price` to `UnitPrice`, the agent refuses the
  file and names the column, then the column is mapped in configuration and the agent restarted.
  Run 4b expects their alerts, and the not-read alert's reason.
- The reason a file was not read goes with its arrival event (`Detail`, at most 300 characters;
  none for a file read) and into the `file_not_read` alert (200); the page shows it.
- A stop lets the alert rules finish for what is already stored, for at most 5 s
  (`EventConsumer.RulesOnStop`, ADR 014).
- Wrap-up: ADR 016 accepted; the README says what runs, how to run the demo and how it is
  checked; the demo plan says what is built.
- Tests: 1 outbox, 1 alert rule, 1 page, 1 consumer (finish on a stop; cut off when hung).

### Measured

- Mutations: B29–B30 (outbox), U6 (page), A24 (rules) in the 00:12–00:48 EST run above, all
  caught; cloud-consumer (02:50–02:53 EST): 9 of 9, N8 and N9 new.
- `run_agent.py` (02:38–02:43 EST): 43/43. The cut-off file was read 14.6 s after the till stalled
  (3 rows stored, 1 set aside), then all 5 rows once and the cut row resolved; the renamed file
  refused with "column 'Price' (for UnitPrice) is not in the header", then read 4.6 s after the
  restart, 3 rows once; the cloud raised 6 alerts, among them `file_not_read` with that reason and
  `rows_quarantined` for the cut-off read. CI on push: see the Actions tab.

### Learned

- The agent tries every file it did not read again after a restart, since configuration only
  changes across one: once the column map is fixed, nothing needs resending.
- The rules run after a batch is marked done, so the run's prompt stop cut them short; the day's
  last batch never held an alert before, which hid it. Replaying the agent's own events into a test
  database showed in a minute that the rules were right and the timing wrong.

### Broke and fixed

- The first 2c check had the till resend the renamed file; the agent had already read it after the
  restart, so the copy was rightly a duplicate. The check now expects the better behaviour.
- The two new alerts were missing from run 4b: the stop cut the rules short. Fixed in the consumer
  (above), not by waiting longer in the test.
- N6 and N7 patterns followed the consumer's old error handling; updated.

---

## Tue Dec 1, 2026 (early morning) — item 6d: sales per half hour on the store's trading day; the agent's time zone checked

### Built

- `GET /api/stores/{storeId}/sales` (`StoreReader.SalesAsync`, ADR 016 decision 10): the store's
  latest trading day by its own clock, per half hour of that clock: sold (quantity times price, a
  returned line counting against its receipt), cancelled (C invoices) and receipts, by event time.
  Exact money (`numeric`, `decimal`). Settings, checked at start: `Currency` (GBP),
  `StoreTimeZone` (Europe/London), `Opens` and `Closes` (07:00 and 22:00, the simulator's hours: an
  assumption; on the half hour; past midnight refused) in `TradingHours`.
- The page (`sales.ts`, `SalesChart.tsx`): the day's sentence and bars; a half hour with no sales
  named only while the store was open, the day's first export included; closed hours drawn pale;
  re-read on an `events` ring.
- The agent's status says its time zone; the health answer gives it, whether it keeps the
  dashboard's clock (same rules count as same), and the dashboard's own; the panel warns when not.
- `cross-spawn` 7.0.6 → 7.1.2 in the lock file (via eslint): GHSA-ghv9-86vm-4v8m, critical,
  Windows only; fixed in releases from 2026-11-28, the advisory published 2026-11-30 (NVD) and
  GitHub-reviewed 2026-12-01 02:58 UTC. Newer than 7 days, under ADR 016's exception for a fix we
  need: the advisory is GitHub-reviewed (CVE-2026-137199), published by the project's maintainer,
  the same npm publisher as 7.0.6; 7.1.1 fixed a second injection, 7.1.2 a regression. The lock's
  hash matches the registry's.
- Tests: 12 server (sales), 6 server (time zone), 11 page (sales, the time-zone warning, the
  API). docker_check: sales against the till files worked out in Python (29 checks);
  the browser check: the sales sentence with the missing export (9 checks).

### Measured

- Mutations: 23:20–23:52 EST, 103 of 103 (page-sales, page-dashboard, page-api,
  cloud-trading-hours, cloud-dashboard-options, cloud-store-reader, cloud-dashboard to W32), then a
  stale W33 pattern stopped it; 00:12–00:48 EST, 143 of 144 (agent-status, sender, outbox,
  page-health, page-alerts, cloud-store-reader, cloud-rules, cloud-dashboard with W33–W34); R26
  survived (below).
- Final run (02:37–02:50 EST): `dotnet test` 352/352, `pytest` 99/99, `npm test` 82/82, build
  300.5 KiB, `npm audit` 0. `docker_check.py` 29/29: the sales answer 2,557 bytes, 29 half hours,
  30,846.52 sold on 852 receipts, 432.22 cancelled, none in 18:30–19:00 (the missing export), each
  half hour equal to the till files' to the penny; the agent keeps Europe/London, as the dashboard
  does. `demo_check.py` 9/9: "23 Nov: £23,636.64 from 671 receipts, up to 19:29 UTC; busiest
  16:30–17:00 UTC (£2,264.40); £432.22 cancelled. No sales arrived for 18:30–19:00 UTC.", 24 bars.

### Learned

- A window length does not fix a gap a closed store makes: 24 hours or 12, read in the morning, it
  spans the night. Opening hours do, and they caught a case the window missed: the day's first
  export.
- Kathmandu (5 h 45 min ahead) is the test that tells the store's half hours from UTC's, and the
  store's day from UTC's date; London's spring-forward day has no 01:00.
- A burst of fresh releases for a security fix is also what a hijacked package looks like: the
  evidence above is why the 7-day exception applied.

### Broke and fixed

- The first sales window (24 hours) named the closed night as missing sales; replaced by the
  trading day.
- "Adds money in pennies" passed with plain addition too; the penny summing and its claim went.
  The busiest-half-hour test had the most sales and receipts in one half hour; its data now differ.
- Patterns gone stale under new code: D11, D13 (the events ring), W33 (the reader's construction).
- R26 survived: a check on the time zone's name before the lookup; .NET's lookup already refuses a
  path. The check went; the test sending `../../../etc/passwd` stayed.

---

## Mon Nov 30, 2026 (late night) — item 6c2: events waiting at the store (ADR 018)

### Built

- The agent sends an `AgentStatus` message straight to Kafka every `StatusEverySeconds` (60 by
  default, 5 in the demo, 0 for none), outside its outbox and only while Kafka answers, waiting at
  most 5 s: events waiting, dead letters, when the oldest waiting event was stored. No event time
  (`Outbox.Waiting`, `AgentStatus.cs`, `OutboxSender`).
- The cloud stores it as an event of its own type; the health answer gives the latest (`agent`), and
  the feeds leave it out. The page says "At the store: nothing waiting…" or "N events waiting…", and
  "Not heard from the store's agent since …" once three intervals pass; it reads the panel every 30 s.
- Tests: 3 sender, 1 outbox, 2 server, 1 alert rule (a status never moves the store's clock), 3 page;
  the timer test also checks the timer stops once signed out. The real run: statuses off in runs
  1–4, every 2 s in run 5 (38 checks); docker_check reads the status (28); the browser check stops
  Kafka and waits for "Not heard" (8).

### Measured

- Mutations (21:45–22:10 EST): agent-status G1–G5, sender S1–S10, outbox G6 and B1–B28,
  cloud-store-reader R1–R15, page-health HL1–HL5, page-dashboard D2–D11 and D13–D15: 77 of 77
  caught, after the fixes below (G6 had survived).
- Tests (21:45 EST, and after the two test fixes at 22:11 EST, same totals): `dotnet test` 331/331;
  `pytest` 99/99; `npm test` 70/70; build 295.0 KiB; `npm audit` 0. `run_agent.py` (21:46:18–21:50:46 EST): 38/38; run 5's agent sent 31 statuses,
  none with an event time, and the day's alerts still equalled run 4's. `docker_check.py`
  (21:50:46–21:54:28 EST): 28/28; status last heard 14 s before the dashboard's clock; dashboard
  peak 77 MiB. `demo_check.py` (21:54:28–21:57:37 EST): 8/8 in Chrome; Kafka stopped, the page said
  "Not heard from the store's agent since 02:57 UTC (it reports every 5 s)"; 4.2 s evidence to
  screen; 66 rings.

### Learned

- An event time on the status did worse than the false alerts predicted: stamped a week ahead, it
  moved the store's clock, the rule judged the real day too old, and the day's missing export was
  never raised.
- A message sent on a timer can land beside a batch a test counts exactly; the real run's pause
  checks count what Kafka wrote, so statuses stay off until run 5.

### Broke and fixed

- The status-clock test first found no alerts: its store had no clock. A sale at 22:30 gives it one.
- Run 5's status check would have crashed on an empty answer; it now fails with a reason.
- The status send repeats the sender's publish line, so the S5 planted bug matched twice and the
  mutation tool stopped, skipping the targets after it. The pattern is exact now; those targets ran
  again.
- G6 survived: an outbox reporting the oldest of all its events, not of those waiting, passed the
  test, since every event in it was stored at the same fake time. The test now moves the clock on
  and sends the oldest, so the two answers differ.
- D5's pattern no longer matched the page's cleanup. Fixed, and D15 added (the health timer left
  running): first caught only by lint (an unused variable); written as a real slip would be, no
  test caught it, so the timer test now signs out and checks no read follows.

---

## Mon Nov 30, 2026 (night) — item 6c1: the data-health panel

### Built

- `GET /api/stores/{storeId}/health` (`StoreReader.HealthAsync`), the last 24 hours of the cloud's
  clock: per feed its records, its files by outcome (files and reads), when last heard and how long
  that event took from the agent to the cloud; rows set aside by reason (ten, each cut to 200
  characters, with the latest file and row, never the content); the cloud's refusals; dead letters.
- The page: `health.ts` (the words), `DataHealth.tsx`; re-read on an `events` ring. Times shown as
  times, never "ago".
- Tests: 2 server (`DashboardTests.Health.cs`), 12 page. Mutations R9–R13, I7–I8, D13, HL1–HL4; D11
  follows the moved line. docker_check reads the health answer; the browser check (7 checks) reads
  the panel.

### Measured

- Mutations (19:16–19:43 EST): 36 of 36 (page-health, page-dashboard, page-api, cloud-store-reader),
  cloud-dashboard 31 of 31; page-health again after the wording fix: 4 of 4.
- Tests (19:43 EST): `dotnet test` 324/324; `pytest` 99/99; `npm test` 67/67; build 294.0 KiB; `npm
  audit` 0. `run_agent.py` (19:43:58–19:48:30 EST): 37/37. `docker_check.py` (19:48:30–19:52:09
  EST): 27/27; health 602 bytes: POS 9,214 records from 29 files, Cooler 2,898 from 2, Scheduling
  17, nothing set aside. `demo_check.py` (19:52:09–19:54:53 EST): 7/7 in Chrome; 4.5 s evidence to
  screen; 39 rings.
- CI on slice b (`c973fca`, 19:10–19:16 EST): 6 of 6 green, "Build and test" again.

### Learned

- The cloud rejects an event whose body names another store than its envelope (`Envelope.cs`, line
  118): a test that put STORE-001 in STORE-002's events found it.
- Reading the page in a real browser finds words a unit test does not question: "no files" under
  Scheduling, an API.

### Broke and fixed

- The health tests' helpers hard-coded STORE-001 inside the event body; STORE-002's events were
  rightly rejected. The helpers take the store.
- Every health query got both parameters, padded with `AND $2 > 0`; each now gets only its own.
- "Scheduling: 17 records; no files": a feed with no files now says nothing about files.

---

## Mon Nov 30, 2026 (evening) — item 6b: each cooler against its limit

### Built

- `GET /api/stores/{storeId}/coolers` (`StoreReader.CoolersAsync`): each cooler in five-minute
  buckets (lowest, highest, defrost reported) over the 24 hours up to the store's latest reading,
  under RLS, with the cooler rule's limit.
- The consumer sends `events STORE-001` in the transaction that stores a batch (`EventStore`); after
  a reconnect the listener rings every panel.
- The page: `coolers.ts` (the sentence, the chart's geometry), `CoolerCharts.tsx` (plain SVG: the
  limit dashed, warm bars red, defrosts grey, warm alerts pink), `latest.ts` (the newest answer wins,
  for both panels). The coolers re-read on an `events` ring.
- Tests: 7 server (`DashboardTests.Coolers.cs`, `EventStoreTests`, `ChangesTests`), 10 page. The
  browser check now also checks the chart (6 checks); docker_check reads the coolers.
- `.env`: `DASHBOARD_STORE_KEY` added (permissions now 600). Docker started after the restart.

### Measured

- Mutations (18:32–18:38 EST): 45 caught of 45 (page-latest, page-coolers, page-dashboard, page-api,
  cloud-store, cloud-store-reader, cloud-changes); cloud-dashboard (18:39–18:53 EST): 31 of 31.
- Tests (18:38 EST): `dotnet test` 322/322; `pytest` 99/99; `npm test` 55/55; lint clean; build
  291.1 KiB; `npm audit` 0.
- `run_agent.py` (18:53:57–18:58:36 EST): 37/37. `docker_check.py` (18:58:36–19:02:22 EST): 27/27;
  coolers 2 × 288 buckets in 45,144 bytes; dashboard 68.4 MiB, peak 77 MiB.
- `demo_check.py` (19:02:22–19:05:06 EST): 6/6 in Chrome; the chart's sentence "COOLER-01: latest
  1.9 °C; highest 17.2 °C at 13:35 UTC; at or above 5 °C in 49 five-minute blocks; 3 defrosts.",
  230 points drawn; 40 rings; **3.9 s** evidence to screen.
- CI on a4 (`f318a8c`): 5 of 6 jobs green, the demo in Chrome among them (3.2 s on CI's machine);
  "Build and test" failed on the listener test below.

### Learned

- Estimate, then measure: I expected about 20 KB for the coolers answer; it is 45 KB.
- Bucket with the extremes, never the average: the spike is the point (R5 plants the average).

### Broke and fixed

- CI: "the listener never sits in a transaction" sampled it running its LISTEN. "Ready" had been
  taken from an idle connection, which a new connection is before its first statement; it now
  waits for the LISTEN itself. Three local runs pass; CI is the proof.
- Two a2 tests expected only `alerts` rings; a stored batch now rings `events` too, and a reconnect
  rings every panel. Updated to the new behaviour.
- `Coolers.tsx` and `coolers.ts` were one file to macOS: renamed `CoolerCharts.tsx`.
- The React linter refused readers built in `useMemo` (refs during rendering): built in the effect.
- Three planted-bug patterns matched twice once the coolers repeated a line: made exact (I3–I6).

---

## Mon Nov 30, 2026 (afternoon, late) — item 6a4: the dashboard in Compose, and in a real browser

### Built

- The cloud image builds the page in a Node 26.13.1 stage (pinned by digest) from the lock file, and
  makes the dashboard's keys folder for its non-root user. `.dockerignore`: `**/node_modules/` and
  the local wwwroot.
- `compose.yaml`: `dashboard` (`serve`, reader login only, the store key, keys on a volume, the page
  from /app/wwwroot, 256 MiB, the only published port: 127.0.0.1:8080). `.env.example`: a fifth
  secret, `DASHBOARD_STORE_KEY`. `serve` refuses a request body over 16 KiB (413).
- `compose.demo.yaml`: the replayer writes the day into an in-memory volume owned by nobody; the
  agent reads it with a 2 s tick and 1 s settle, starting once the replayer's folders exist.
- `tools/demo_check.py` + `src/dashboard-web/e2e/demo.spec.ts` (Playwright 1.65.1, Google Chrome as
  installed, no browser downloaded): the replayed day at 300x through the whole system, watched in
  Chrome. CI job "Demo in a real browser". `docker_check.py`: 3 more checks and the dashboard in 4.
- Mutation X1 (`demo-policy`, through the demo): a policy that refuses the stylesheet.

### Measured

- `python3 -I tools/demo_check.py "$PWD"` (14:45:52–14:48:45 EST): 5/5 in Google Chrome 158. No
  violation under the policy; one WebSocket to the hub, 2 rings, no polling; both alerts appeared
  while the page was open, marked new; another store 404. **Evidence written → alert on screen:
  4.4 s** for the warm cooler. Alerts answer 530 bytes. Dashboard 41.7 MiB, peak 48 MiB.
- Again on the final code (15:01:51–15:04:36 EST): 5/5; **4.0 s**; 529 bytes; dashboard 44.2 MiB,
  peak 52 MiB. Two runs so far: 4.4 s and 4.0 s.
- `python3 -I tools/mutate.py "$PWD" demo-policy` (14:49:17–14:52:11 EST): X1 caught (1 violation
  event, 1 console message).
- Tests (14:52–14:53 EST): `dotnet test` 316/316; `pytest` 99/99; `npm test` 45/45; lint clean;
  build 286.6 KiB, no source maps; `npm audit` 0 vulnerabilities.
- `python3 -I tools/run_agent.py "$PWD"` (14:53:33–14:58:10 EST): 37/37.
  `python3 -I tools/docker_check.py "$PWD"` (14:58:10–15:01:51 EST): 27/27; alerts answer 529 bytes
  for the day's 2 alerts; agent 95.7 MiB, Kafka 384.4 MiB (peak 399), PostgreSQL 55.6 MiB (peak
  144), cloud 76.3 MiB (peak 83), dashboard 60.7 MiB (peak 67).
- Disk: `docker builder prune` freed 5.35 GB inside Docker's disk (macOS's free space did not change:
  Docker Desktop's disk file does not shrink by itself).

### Learned

- A browser check that passes proves nothing until it has failed: the refused stylesheet showed the
  policy watch works.
- Docker's log timestamps and the browser's clock are the same machine's, so one end-to-end time
  can be measured without changing the pipeline.
- A tmpfs volume with `uid=` gives a non-root container a writable shared folder without root.

### Broke and fixed

- The "no ports published" check now reads "only the dashboard's, on this machine"; the login check
  tells containers apart by their address, since the dashboard's reader login is now there too.

---

## Mon Nov 30, 2026 (afternoon, later) — item 6a3: the store's page

### Built

- `src/dashboard-web/` (React 19, TypeScript 6, Vite 8, SignalR's client): sign-in with a store's
  key, then the store the server names; the alerts in the server's order, in plain words with what
  to check (`alerts.ts`); "New" on what arrived while the page was open; a re-read on every ring for
  its panel and every (re)connect; an older answer arriving late is dropped; a cut-off page asks
  whether the session ended; times in UTC. Built into `src/CloudService/wwwroot/` (git-ignored);
  `scripts/check-build.mjs` fails the build on a source map.
- `serve`: the page from `PageFolder` (refuses to start if it has no index.html); every answer with
  a Content Security Policy (this site only, no inline script, no framing) and `no-referrer`;
  index.html `no-cache`, hashed files cached a year; `.map` never served.
- Packages: exact versions, the 7-day rule applied to the whole tree (`npm install --before`),
  `ignore-scripts`; CI's new "Dashboard page" job: `npm ci`, `npm audit`, lint, tests, build.
  `.dockerignore` now leaves out `**/node_modules/` and the local wwwroot.
- Tests: 45 Vitest (`alerts`, `api`, `live`, `App`, the build check), 4 in `DashboardTests.Page.cs`.
  Mutations U1–U5, D1–D10, S1–S3, I1–I4, V1–V4, B1–B2 (`page-*`), W26–W31 (`cloud-dashboard`).

### Measured

- Versions and the lock: in ADR 016 (262 lock entries checked, the newest 2026-11-23T17:10Z; 0
  vulnerabilities). The build: 3 files, 286.6 KiB (the script 87 KB gzipped).
- `python3 -I tools/mutate.py "$PWD" page-alerts page-dashboard page-signin page-api page-live
  page-build page-check` (13:54:21–13:55:37 EST): 27 bugs, 27 caught. `… cloud-dashboard`
  (13:56:05–14:08:59 EST): 31 bugs, 31 caught.
- Tests (14:09–14:10 EST): `dotnet test` 316/316; `pytest sim/tests/` 99/99; `npm test` 45/45.
- `python3 -I tools/run_agent.py "$PWD"` (14:10:07–14:14:51 EST): 37/37.
  `python3 -I tools/docker_check.py "$PWD"` (14:14:51–14:18:43 EST): 24/24; agent 103.4 MiB, Kafka
  378.8 MiB (peak 394), PostgreSQL 50.4 MiB (peak 139), cloud 66.6 MiB (peak 73).
- Not measured yet: the page in a real browser (a4, Playwright); the size of an alerts answer.
- Disk: 5.4 GiB free at 14:10, 7.4 GiB after the runs; Docker's build cache holds 7.1 GB (5.35 GB
  reclaimable), `~/.npm` 1.8 GB.

### Learned

- A test can pass by accident on the machine that runs it: CI's machines are in UTC, so the tests
  now run in UTC+5:30 and a page showing the machine's own zone fails.
- `.dockerignore`'s `node_modules/` matches only at the root; `**/node_modules/` at any depth.
- The React hooks linter (v7) refuses a read started in an effect if it could set state at once:
  state changes go in the request's callbacks.

### Broke and fixed

- A key made by joining fields with a separator can make two alerts one: now JSON of the fields.
- A test built a rejected promise before anything listened, and Vitest reported it unhandled: the
  failure is now delivered after the page asks.
- The source-map bug (B1) really built maps into wwwroot; rebuilt clean after (0 `.map` files).
- `api.ts`, `live.ts` and the build check had no tests at first; each now has its own, and planted
  bugs in each are caught.

---

## Mon Nov 30, 2026 (afternoon) — the replayer: a simulated day delivered over time (ADR 017)

### Built

- `sim/replay.py`: copies a finished day into a live folder over time (default 120x, a 10 s tick,
  from 07:00): exports whole at their slots (hidden name, then renamed), cooler logs grown by whole
  lines; at the end byte for byte the simulator's. Readings run one tick behind the till, so an
  export always arrives a tick before any reading that could call it missing. Refuses a folder with
  files, a live folder inside the feeds, any file that is not a feed, a log out of order or without
  time zones.
- `sim/tests/test_replay.py` (25, on a fake clock). Mutations P1–P11 (`replay`), and P1 through the
  real run (`real-run-replay`).
- `tools/run_agent.py` run 5: the day replayed at 1,200x through a fresh agent, topic, consumer group
  and emptied cloud; the alerts must equal run 4's for the day, each first seen while the replay runs.

### Measured

- `pytest sim/tests/` 99/99; `dotnet test` 312/312 (13:17 EST).
- `python3 -I tools/mutate.py "$PWD" replay` (13:05:44–13:06:03 EST): 11 bugs, 11 caught.
- `python3 -I tools/run_agent.py "$PWD"` (13:07:21–13:11:58 EST): 37/37, 4 min 37 s (was 3 min 21 s).
  Run 5: the day in 60.1 s; 9,214 sales and 2,898 readings, each stored once; cooler logs read 10
  times each as they grew; the warm cooler (store 12:49) in PostgreSQL 27.5 s in, the missing export
  (store 19:15) 45.6 s in, the same two alerts as run 4's day.
- `python3 -I tools/mutate.py "$PWD" real-run-replay` (13:12:32–13:16:56 EST): P1 (no lag) **survived**
  the whole real run. Negative result, in ADR 017: the unit test guards the lag, run 5 does not.
- `python3 -I tools/docker_check.py "$PWD"` (13:18:02–13:21:29 EST): 24/24; agent 105.9 MiB, Kafka
  383.2 MiB (peak 398), PostgreSQL 50.1 MiB (peak 145), cloud 84.2 MiB (peak 91).

### Learned

- Compressing time shrinks the gaps between writes but not the reader's delays: at 120x the rule's
  15-minute grace is 7.5 seconds. A replay must keep the order data arrives in, not just its times.
- A check that passes with the bug planted is a finding: the race needs a write between two folder
  scans milliseconds apart, so only a deterministic test of the ordering rule can guard it.

### Broke and fixed

- With the "folder must be empty" check removed (P7), the CLI test's refusal call replayed for real
  at 120x and the mutation run hit its 5-minute limit. That call now runs fast too.
- P11 survived: "the feeds inside the live folder" can never pass the "must be empty" check, so that
  part was dead code. Removed; P11 now plants "the live folder inside the feeds" and is caught.
- A sanity count in a per-tick test assumed many ticks; from noon at 1,200x a day is 8. The per-tick
  tests now run at both paces.

---

## Mon Nov 30, 2026 (midday) — item 6a2: a committed alert rings its store's open pages

### Built

- `Storage/Changes.cs`: the notice, `alerts STORE-001` on channel `storebridge_changes`, sent and
  read in one place. `AlertRules.RaiseAsync` sends one per store that got a new alert, inside the
  transaction that stores it (`INSERT … RETURNING store_id`), so it arrives only after the commit.
- `Dashboard/ChangeListener.cs`: one unpooled reader connection that only waits (never in a
  transaction); every 30 s of quiet it reads `pg_notification_queue_usage()`, warning at 50%, which
  also finds a dead link. After each (re)connect it rings every page. Rings a store at once, then at
  most once a second. Text that is not a notice is ignored.
- `Dashboard/StoreHub.cs` at `/hub`: no methods a page can call; joins `store:<the cookie's store>`.
  Needs a session, WebSockets only, the API's rate limit, closed when the session ends. Any request
  whose `Origin` is another site gets 403 (cross-site WebSocket hijacking).
- Tests: 8 in `DashboardTests.Live.cs` (SignalR's .NET client 10.0.15 as the page), 10 in
  `ChangesTests`, 1 in `AlertRulesTests`. Mutations: A22–A23, W20–W25, C1–C4 (`cloud-changes`),
  L1–L5 (`cloud-listener`), H1–H2 (`cloud-hub`); A10's pattern follows the `RETURNING`.

### Measured

- Tests (12:08 EST): `dotnet test` 312/312 (293 + 19); `pytest sim/tests/` 74/74 (11:51).
- `python3 -I tools/mutate.py "$PWD" cloud-changes cloud-hub cloud-listener cloud-rules
  cloud-dashboard` (11:50:36–12:07:11 EST): 58 bugs, 57 caught; C3 survived (below), then
  `cloud-changes` again (12:07:28–12:08:03): 4 of 4.
- `python3 -I tools/run_agent.py "$PWD"` (12:08:39–12:12:00 EST): 33/33; the same 4 alerts.
- `python3 -I tools/docker_check.py "$PWD"` (12:12:04–12:15:38 EST): 24/24; agent 101.7 MiB,
  Kafka 386.1 MiB (peak 401), PostgreSQL 50.5 MiB (peak 140), cloud 74.1 MiB (peak 80).
- Not measured yet: the size of an alerts answer (a4).

### Learned

- NOTIFY is delivered on commit and never on rollback, and stays inside one database: each test
  database hears only its own.
- A listener in a transaction holds PostgreSQL's notice queue for everyone; at 8 GB the consumer's
  commits would fail. `pg_stat_activity` shows it: the test checks `state = 'idle'`.
- Browsers apply the same-origin rule to `fetch`, not to WebSockets; `Origin` is the server's check.
- SignalR ends an expired session's connection on the real clock, not the cookie's `TimeProvider`.

### Broke and fixed

- Teardown logged `ObjectDisposedException` from SignalR: the tests disposed each server without
  stopping it, so live connections closed after its services were gone. The tests now stop it first,
  as a real shutdown does.
- Mutation C3 (a one-store notice skipped) survived: every direct test sent a rollback or two stores.
  `ChangesTests` now commits one store alone; caught.

---

## Mon Nov 30, 2026 (early morning) — item 6a1: the dashboard's server, the store check, the session cookie

### Built

- ADR 016 (proposed), written before any code: the dashboard's server is its own container from
  the cloud image, logged in as `storebridge_reader` only; the store comes from a session cookie,
  never the address; one origin, so no CORS headers; live updates as a database notice, then a read
  (a2); rate limits; the front-end stack; npm's 7-day rule (also in CLAUDE.md).
- `CloudService serve` (`src/CloudService/Dashboard/`): `POST`, `GET` and `DELETE /api/session` (a
  store's key, compared in constant time, for an encrypted cookie: `HttpOnly`, `SameSite=Strict`,
  `Secure` and `__Host-` unless the local-demo switch is on, 8 hours, not extended by use) and
  `GET /api/stores/{storeId}/alerts` (the newest 200 by when they were stored). Every URL under
  `/api/stores/{storeId}` passes one store check, 404 for any other store; reads run under RLS for
  the cookie's store, with no `WHERE store_id` of their own. 5 sign-in tries and 120 requests a
  minute per client address, then 429; `nosniff`; `no-store`. It refuses to start as any role but
  the reader, without store keys, with a key under 16 characters, or without a keys folder.
- `Schema.RequireReadyAsync` can require one role. Tests: `DashboardTests` (17), TestHost 10.0.15.
  Mutations W1–W19, R1–R4, S7, C6; C2's pattern follows the changed check.

### Measured

- Versions (npm registry, nodejs.org, NuGet; about 01:35 EST): in ADR 016.
- Tests (02:25 EST): `dotnet test` 293/293 (276 + 17); `pytest sim/tests/` 74/74; no vulnerable
  packages.
- `python3 -I tools/mutate.py "$PWD" cloud-dashboard cloud-store-reader cloud-schema-alerts
  cloud-schema-code` (02:20:58–02:24:24 EST): 30 bugs, 30 caught.
- `python3 -I tools/run_agent.py "$PWD"` (02:26:05–02:29:32 EST): 33/33; the same 4 alerts.
- `python3 -I tools/docker_check.py "$PWD"` (02:29:42–02:33:16 EST): 24/24; agent 107.5 MiB,
  Kafka 383.9 MiB (peak 400), PostgreSQL 50.2 MiB (peak 140), cloud 72.9 MiB (peak 82).
- Not measured yet: the size of an alerts answer (a4, from the real run's alerts).

### Learned

- The store check is three walls, each with a bug that removes it and a test that catches it: the
  filter (W1), the read scoped to the cookie's store (R1), RLS itself (S7).
- A "send me only what is new" cursor on time can skip an alert forever, because transactions
  commit out of order; re-reading the newest 200 and merging by key cannot.
- PostgreSQL: a notice is delivered only on commit, and if its queue fills, "transactions calling
  NOTIFY will fail at commit". Only a listener sitting in a transaction can fill it (a2 guards it).
- A stateless cookie cannot be taken back: signing out deletes the browser's copy only.

### Broke and fixed

- The first test run wrote a cookie key to `~/.aspnet/DataProtection-Keys`: told to keep its keys in
  memory, ASP.NET Core still saved one at startup. The file (02:17:18, its ID matching the log) was
  removed; the keys folder is now a required setting, and a test restarts the server on it.
- A test expected `<` escaped in the answer; a `JsonElement` read from PostgreSQL is written as it
  came. The assertion went; the defence (`application/json`, `nosniff`, the page) is in ADR 016.
- Reviewing before the mutations: ordering by stored time, and the session's 8 hours, had no test
  that could fail. A late-arriving alert and a fake clock now pin them (R4, W18, W19 caught).
- A 403 handler that nothing could reach was removed; it returns with roles, with a test.

---

## Sun Nov 29, 2026 (late night) — a defrost-aware cooler rule; alerts for files not stored

### Built

- ADR 015 (accepted), its protocol written at 22:28 EST before any code or run: rule A no longer
  counts time the cooler's controller reports a defrost, for at most 40 minutes a defrost. Seeds
  6–25 became tuning data (their results were read); seeds 26–45 are the new held-out set, with a
  fault never tuned on, a stuck defrost.
- Simulator: the controller's defrost state in each cooler file (`defrost_active`: its state at
  midnight, then each change); `--stuck-defrost` (with `--held-out`). The edge agent needed no
  change: it passes any numeric metric through.
- Cloud: rule C (`file_not_read`, warning: a file rejected whole, too large, refused or empty) and
  rule D (`rows_quarantined`, info, with that read's count), ADR 014 decision 6. Before them, a
  till update that renamed a column would have lost every export with no alert: rule B counts a
  rejected file as received. `RuleOptions.DefrostMaxMinutes`.
- Tests: 15 new rule tests (one runs the renamed column through the real edge parser, outbox and
  envelope into the cloud); 5 new simulator tests; the real run now also checks one quarantine
  alert per broken till file. Mutations A11–A21 and G7–G10.
- Roadmap (Google Doc, the master): Status cells for items 5, 6 and the alert-eval row.

### Measured

- Tests 22:51–22:52 EST: `dotnet test` 276/276; `pytest sim/tests/` 74/74; no vulnerable packages.
- Mutations: `cloud-rules` 21/21 caught (22:33–22:37 EST), `sim-generator` 10/10 (22:40–22:41 EST);
  every default target 217/217 (23:11–23:29 EST, after the disk incident below), then
  `docker_check.py` 24/24 again (23:29–23:32 EST).
- Seeds 1–25 compared with the committed simulator's output (22:40 EST): 815 files, 0 differ once
  the defrost rows are taken out.
- Tune, seeds 1–25 (22:42–22:47 EST): N = 45 again; 11 false alarms at N = 15, all power blips.
- Held out, seeds 26–45 (22:47–22:51 EST): cooler 20/20, 0 false alarms, stuck defrost 6/6;
  exports 26/26, 0 false; median 47.5 minutes to detect, max 89. Table in ADR 015.
- Real run, `python3 -I tools/run_agent.py "$PWD"` (22:52–22:56 EST): 33/33; the cloud's own rules
  raised 4 alerts, the day's 2 labelled incidents and one `rows_quarantined` for each broken till
  file (`pos_bad_quote.csv`, `pos_long_line.csv`).
- `python3 -I tools/docker_check.py "$PWD"` (22:56–22:59 EST): 24/24; 12,160 events, 18 more than
  item 5d's (the coolers' defrost states); PostgreSQL 50.6 MiB (peak 139), cloud 66.1 MiB (peak 74).

### Learned

- A held-out set is spent once its results are read; a fix needs fresh seeds and a new fault.
- The fix left N where it was: power blips, not defrosts, set the floor. 0 in 20 does not prove
  precision improved on 1 in 20.
- "Received" and "stored" are different facts; a rule built on one needs a rule for the other.

### Broke and fixed

- The label checks read every row of a cooler file as a temperature; with defrost rows in the
  file they now read `air_temperature_c` only, and the defrost states are kept out of the list
  the labels are computed from.
- The first full mutation run stopped at 23:05 EST with the disk full (1.8 GiB free), no summary
  written, one mutation left in `FileDropSetup.cs` (restored from git). A cause found on the way:
  the evaluation and the real run removed their Kafka and PostgreSQL containers but not the
  containers' anonymous volumes, about 2 GB from tonight's six runs alone. Now `docker rm -f -v`;
  the real run after the fix (23:07–23:11 EST, 33/33) left none (140 dangling volumes before and
  after). The six already leaked (2,016 MB by `docker system df -v`) were removed on Nov 30 at
  01:21 EST; 134 older dangling volumes (794 MB) are kept, as nothing shows they are this repo's.

---

## Sun Nov 29, 2026 (night) — items 5e–5f: two alert rules, tuned on five seeds, scored on twenty others

### Built

- ADR 014 (accepted): the rules are SQL over `events` in the cloud, run after each stored batch,
  alerts add-only; event time. Rule A: every reading at or above 5 °C for N minutes. Rule B: a slot's
  export not received 15 minutes after it was due. Candidates, split, held-out faults, matching and
  targets were written down before any rule ran.
- Edge: a `FileReceived` event for every recorded file (counts only, in the ledger entry's
  transaction; a retry after a restart is announced once), so an export with no sales is not missing.
- Simulator: defrosts from manufacturers' documents (20–40 minutes, rising 5.6–11.1 °C);
  `--held-out` adds a door left ajar, an overnight compressor failure, two exports missing in a row,
  and benign a power blip and a zero-sales export, from a random stream of their own; `--first-store`.
- Cloud: schema 002 (`alerts`, row-level security, an index); `Alerts/AlertRules.cs`; the consumer
  runs the rules after each batch, for every store at startup, and retries a failure after the next
  batch; `CloudService rules` lists what they find, read-only.
- `sim/eval_alerts.py`: each store-day through the real agent, Kafka and cloud service; precision,
  recall, F1, Wilson 95% intervals, minutes to detect, recall by fault kind, every miss and false
  alarm. CI job `alert-eval` runs the held-out split on every push.
- Real run: run 4b checks the cloud's own alerts. `mutate.py`: B25–B28, G1–G6, A1–A10, N5–N7.

### Numbers measured (and how)

- `python3 -I sim/eval_alerts.py "$PWD" tune` (seeds 1–5, 20:16–20:17 EST, 44 s): cooler faults 5/5
  at every N; false alarms 38 (N = 15), 6 (30), 0 (45, 60, 90); **N = 45** picked by the frozen rule
  and written to `appsettings.json` before the held-out seeds existed. Exports 5/5, none false.
- `python3 -I sim/eval_alerts.py "$PWD" held-out` (seeds 6–25, 20:17–20:20 EST, 141 s): cooler 20/20
  (compressor 8/8, overnight 5/5, door ajar 7/7), 1 false alarm, precision 0.952 [0.773, 0.992],
  recall 1.0 [0.839, 1.0], median 45 minutes to detect; exports 30/30, none false, precision and
  recall 1.0 [0.886, 1.0]. Every target met.
- `python3 -I tools/run_agent.py "$PWD"`: 33/33 (20:21–20:25 EST); 12,229 events, 22 repeats for
  12,251 messages; 500 read again; the cloud's own rules raised 2 alerts, the day's 2 incidents.
- `python3 -I tools/docker_check.py "$PWD"`: 24/24 (20:25–20:28 EST); PostgreSQL 48.2 MiB (peak 137),
  cloud 74.2 MiB (peak 82).
- `python3 -I tools/mutate.py "$PWD"` (every target but the real-run ones; 20:28–20:40 EST): 202 bugs,
  202 caught. `dotnet test` 261/261, Python 69/69, no vulnerable packages (20:20–20:21 EST).

### Learned

- Defrosts last 20–40 minutes (Polar King, Heatcraft); the simulator's 7 would have tuned N far too
  short. Real sources first, then tune.
- The held-out false alarm: a power blip ran into a defrost, warm for 47 minutes. A rule that knows
  only "how long" cannot tell two benign causes back to back from a fault; left as found.
- 20 of 20 is "at least 84%" at 95% confidence (Wilson), not 100%.

### Broke, and how it was fixed

- Saving `FileReceived` before the ledger entry turned a refused ledger write into a null-reference
  error; it is saved after it now, in the same transaction.
- Found while writing the rule tests: one sale stamped 2099 moved a store's clock past its real
  day and silenced rule B. Events dated over an hour after they were received are left out of the
  clock; a test and A5 put it back and fail.
- The cooler tests' noon readings made the morning's export slots due; moved to 05:00. A hand count
  fixed one expected minute. N5 and N7 did not build at first (warnings are errors); rewritten.
- A fault's `peak_c` was the day's maximum, which a defrost could supply; now its own window (G5).

---

## Sun Nov 29, 2026 (evening) — item 5d: the cloud service in Compose and in the real run

### Built

- `src/CloudService/Dockerfile`: the edge's pattern (SDK 10.0.404 to build, ASP.NET Core runtime
  10.0.15 to run, non-root). `compose.yaml`: `postgres` (pinned digest, its own uid 999, no
  capabilities, read-only image, 512 MiB, health check over TCP), `cloud-migrate` (one-shot, the
  only holder of the admin password), `cloud` (the ingest login, no ports). `.env.example`: three
  PostgreSQL passwords; every `docker compose` command now needs all four secrets.
- `docker_check.py`: 24 checks. New: every message stored once; the one-shot migrate and an
  ingest-only login; Kafka's retention; PostgreSQL and the cloud locked down. Ports are read with
  `docker port`.
- `run_agent.py`: run 4, the real cloud service on the real run's topic, killed with SIGKILL after
  its first batch and restarted (three new checks); the log check covers the database passwords.
  `mutate.py`: `real-run-consumer` (R5, R6). ADR 013 accepted; CLAUDE.md, the CI comment, learning
  notes.

### Numbers measured (and how)

- `python3 -I tools/run_agent.py "$PWD"`: 32/32 (18:02–18:06 EST). Killed with 500 messages stored
  and 0 committed; the restart read those 500 again; PostgreSQL holds the outbox's 12,191 events,
  20 repeats, 0 rejected, for 12,211 messages; SIGTERM: exit 0 in 0.8 s, 12,211 of 12,211 committed.
- `python3 -I tools/docker_check.py "$PWD"`: 24/24 (18:06–18:10 EST). After the day: PostgreSQL
  47.6 MiB (peak 135), cloud 64.9 MiB (peak 72), Kafka 354.9 MiB (peak 370), agent 80.1 MiB.
- `python3 -I tools/mutate.py "$PWD" real-run-consumer` (18:10–18:17 EST): R5 left 12,210 of 12,211
  committed, R6 12,212; both caught.
- After a crash the restarted consumer got its partitions 43 s later, after a stop 3 s later
  (`docker kill`/`docker stop`, `docker start`, `docker logs -t`; 18:18 EST): Kafka waits for the
  dead member's 45 s session. Kept; ADR 013.
- `dotnet test` 242/242, Python 62 (18:20 EST). The cloud image: 405 MB (`docker image ls`, arm64).

### Learned

- While PostgreSQL's image sets up a new volume, a temporary server answers on the socket only, so
  the health check asks over TCP.
- `docker compose port` prints `:0` for a port the image declares and compose does not publish;
  `docker port <container>` lists only what is published.
- Npgsql 10 and later look for Kerberos (GSSAPI) by default and log an error where its library is
  missing; harmless (Npgsql's docs), removed with `GSS Encryption Mode=Disable`.

### Broke, and how it was fixed

- The first container check failed "no ports published": PostgreSQL's `:0`. Now `docker port`;
  checked that it reports a published port (`-p 127.0.0.1:0:5432` gave `5432/tcp -> 127.0.0.1:55000`).
- The first real run crashed in run 4: a new helper named `stored` was replaced by run 1b's
  variable `stored`. Renamed `in_cloud()`; the other new names checked for the same clash.
- The cloud's log had `Cannot load library libgssapi_krb5.so.2`: `GSS Encryption Mode=Disable` in
  both connection strings, so the "no errors in the logs" check stays strict.

---

## Sun Nov 29, 2026 (afternoon) — items 5a–5c: the cloud service stores each event once

### Built

- ADR 013 (proposed): PostgreSQL 18 through Npgsql; every Kafka message lands in exactly one of
  `events` (primary key `(store_id, key)`), `repeats` (same bytes, another offset) or `rejected`
  (whole, with its reason), each keyed so a re-read changes nothing; Kafka's automatic commit on
  and its automatic store off, `StoreOffset` only after PostgreSQL commits; two roles with
  row-level security; one bad message costs one row.
- `src/CloudService`: the schema as embedded SQL files and a `migrate` command (one transaction,
  advisory lock, role passwords from the environment); `EnvelopeReader` (version, store matches
  the Kafka key and `Data.StoreId`, IDs without control characters, a property named twice
  refused, times must state an offset); `EventStore`; `EventConsumer` and `KafkaMessageSource`;
  settings checked at startup; refuses to start as a superuser or on another schema version.
- `tests/CloudService.Tests`: 48 tests on a real PostgreSQL (Testcontainers, the pinned image),
  including a contract test that reads the edge agent's own `OutboxSender.Envelope()` bytes.
- `mutate.py`: picks the test project from the source path, runs several test classes per
  target; seven `cloud-*` targets. CLAUDE.md layout and commands; learning notes Part 6.
- The fake clock for tests (`Microsoft.Extensions.TimeProvider.Testing`) 10.11.1 → 11.0.1 in both
  test projects: the newest stable (NuGet, published 2026-11-21; 10.11.1 a day earlier), with its
  own `net10.0` build and no dependencies. Tests only; in no image.

### Numbers measured (and how)

- Versions, from NuGet's API, Microsoft's release metadata, postgresql.org and Azure's docs
  (15:35–15:38 EST): Npgsql 11.0.0, Confluent.Kafka 2.16.0, Testcontainers.PostgreSql 4.17.0,
  .NET 10.0.15; PostgreSQL 19.0 is in Azure preview in one region, so 18.7, by digest, arm64.
- PostgreSQL's memory alone (`docker stats`, `memory.peak`, the real run's events loaded by COPY,
  15:38–15:39 EST): 50.3 MiB idle, 62.6 MiB with one store-day, 150.4 MiB with ten, peak 333.2 MiB;
  under a 256 MiB limit no out-of-memory kill. Table in ADR 013.
- Cloud tests: 48/48 five runs in a row, 3.5–4.2 s each (16:03 EST). `dotnet test`: 242 (194 edge
  agent, 48 cloud); Python 62; no vulnerable packages (16:11 EST).
- `python3 -I tools/mutate.py "$PWD" cloud-envelope cloud-store cloud-schema cloud-schema-code
  cloud-consumer cloud-kafka cloud-setup`: 33 bugs, 33 caught (16:05–16:10 EST).
- `python3 -I tools/run_agent.py "$PWD"`: 29/29 (16:11–16:14 EST), 12,211 messages for 12,191
  events, 20 repeats. `python3 -I tools/docker_check.py "$PWD"`: 20/20 (16:14–16:17 EST); Kafka
  379.7 MiB (peak 394), agent 160.7 MiB. Both unchanged: the cloud service is not in them until 5d.
- CI on c0fe4f9 (17:30–17:34 EST): all three jobs green; 241 passed and 1 skipped (the raw UCI
  export is git-ignored, as before), so the 48 cloud tests ran on GitHub's runner with Docker.
- Fake clock 11.0.1: `dotnet test` 242/242, no vulnerable packages (17:31–17:32 EST);
  `python3 -I tools/mutate.py "$PWD" scanner connector outbox sender worker tokens scheduling
  cloud-consumer` (every target whose tests use the fake clock): 96 bugs, 96 caught (17:32–17:36
  EST); real run 29/29 (17:36–17:38 EST); `docker_check.py` 20/20 (17:38–17:42 EST).

### Learned

- Kafka's consumer has two switches: which messages count as done (store) and when that is
  written to Kafka (commit). Automatic commit is safe only with the store done by hand.
- A driver (Npgsql, psycopg) and Spark are different layers; Spark writes through a driver too.
- PostgreSQL lets superusers and a table's owner past row-level security; a setting made with
  `set_config(…, true)` ends with its transaction, so pooled connections do not leak a store.
- After `await`, code continues on the thread that finished the awaited task. A fake clock
  finishes it on the test's thread.

### Broke, and how it was fixed

- The consumer tests hung: the fake clock resumed the consumer on the test's thread, and its loop,
  which blocks on reads, never gave it back. `await Task.Yield()` at each turn; the tests now have
  a 60 s timeout, and N4 (the yield removed) is caught.
- A message PostgreSQL refused (`\u0000` in `jsonb`, 22P05) was rejected without its store and
  key. The rejected row now keeps both; D7 puts the bug back and is caught.
- E7's first version did not build (an unused variable); fixed and run again, caught.

---

## Sun Nov 29, 2026 — item 4c: Kafka taken away, the agent killed mid-send; nothing lost, repeats kept once

### Built

- `run_agent.py`, run 3: Kafka stopped while the agent runs (its port refuses), then back; then
  paused (its port accepts, nothing answers). With Kafka paused, the agent is killed with
  `SIGKILL` while a batch is on the wire. Run 3b sends that batch again and is stopped with
  `SIGTERM` the same way; run 3c sends the rest. The run now ends by acting as the cloud's
  consumer: keeping one message per key, it must hold exactly the outbox's events (key, type,
  connector, source, stored time, data), and every repeat must be an identical copy. The repeats
  must be exactly the batches Kafka wrote after the agent stopped. 29 checks (was 22).
- `mutate.py`: S10 (the envelope stamped when sent), and two targets that put each bug through the
  real run, used only when named: `real-run-sender` (R1–R3) and `real-run-publisher` (R4).
- `OutboxSenderTests`: the envelope's type and stored time are checked, with the event sent an
  hour after it was stored.
- ADR 011, decision 6 as built, three alternatives. Learning notes, CLAUDE.md, the CI job's name.

### Numbers measured (and how)

- `python3 -I tools/run_agent.py "$PWD"`: 29/29 at 00:58, 01:19 and 01:22 EST, 2 min 20–29 s
  each. The same each time:
  - Kafka refused: an export was still read (3.7–4.0 s), and the warning came 30.0–30.2 s later.
  - Kafka back: everything was sent 0.1 s after it was ready, with no restart.
  - Killed with Kafka paused: Kafka wrote the 10 events in flight when it woke.
  - The stop with Kafka paused: exit code 0 after 5.1–5.2 s.
  - The topic: 12,211 messages for 12,191 events, 20 repeats, exactly the two paused batches.
- `python3 -I tools/mutate.py "$PWD" sender`: 10 bugs, 10 caught (01:02–01:03). S10 run against
  the test as it was yesterday: survived.
- `python3 -I tools/mutate.py "$PWD" real-run-sender real-run-publisher` (01:03–01:19): 4 bugs, 4
  caught. R4 (flush before closing) made the stop take 29.2 s.
- `python3 -I tools/docker_check.py "$PWD"`: 20/20 (01:24–01:27). Kafka 378.8 MiB, peak 394 MiB.
- Tests: .NET 194, Python 62 (01:05).

### Learned

- A paused broker still takes in what is sent, and writes it when it wakes, even after the sender
  has died. That is the at-least-once window made visible: in Kafka, never marked sent. The real
  run had never seen a repeat (4b, three runs: 0); now it makes 20 every run, on purpose.
- A quiet link is the harder outage: a refused one fails at once, a quiet one only at the end of a
  timeout. Every wait needs a limit.
- `docker stop` sends `SIGTERM`, waits 10 s, then `SIGKILL`; .NET's host would wait 30 s. The
  sender's 5 s limit on the batch in flight is what keeps the agent inside Docker's 10.

### Broke, and how it was fixed

- Nothing in the agent: run 3 passed the first time, and all four bugs put through it were caught.
- A test gap: no unit test checked the envelope's stored time, so stamping the send time passed
  (S10 survived). `OutboxSenderTests` now sends an hour after storing and checks it.

---

## Sat Nov 28, 2026 (day) — item 4b: the outbox is sent to Kafka; one bad quote costs one row

### Built

- `OutboxSender` (`src/EdgeAgent/Sending/`): runs beside the Worker. The oldest unsent events, 500 at
  a time, each one JSON envelope (`Version`, `Key`, `StoreId`, `Type`, `Connector`, `Source`,
  `StoredAt`, `Data`), through Confluent.Kafka 2.16.0's idempotent producer (`acks=all`), keyed by the
  store, marked sent only once acknowledged. Only the agent's own checks dead-letter (over
  1,000,000 bytes, payload not JSON); Kafka's errors are retried after doubling, jittered pauses; a
  dead letter gets a notice without its content; a fatal producer error builds a new producer.
  `EdgeAgent:Kafka`, off unless set; plain Kafka only with `AllowPlaintext`.
- Outbox schema version 2, by migration: `sent_at`, `dead_reason`, an index on unsent rows;
  `Unsent`, `Pending`, `RecordBatch`. An outbox from 4a is upgraded with its events kept.
- ADR 012: one row per line; a line over 10,000 characters quarantined unread; quarantined content
  never cut, stored in parts of 100,000 characters with a SHA-256 of the whole; the scheduling
  feed's 2,000-character cut removed; a grown file no longer stores its last row again (009).
- Kafka in Compose: `apache/kafka:4.4.0` by digest, heap 256 MiB, limit 768 MiB, read-only (settings
  folder in memory, logs to standard output via `kafka/log4j2.yaml`, no GC log file), no ports,
  auto-create off; `kafka-init` makes `store-events`.
- Dockerfile: published for its own platform only. Stale comments fixed (Dockerfile, compose,
  `Worker.cs`, `Outbox.cs`).
- `run_agent.py`: its own Kafka container; two till files nobody designed for (an unclosed quote
  mid-file, a 3,000,000-character line); 22 checks. `docker_check.py`: every event in the topic
  once, Kafka locked down, restart sends nothing again; 20 checks. `mutate.py`: `sender` and
  `kafka-setup` targets. ADRs 011 and 012; 005, 009, 010 marked; learning notes; CLAUDE.md.

### Numbers measured (and how)

- Kafka's memory before Compose (the broker alone, a second container sending 362-byte messages,
  `docker stats` and `memory.peak`): default 1 GiB heap 509.6 MiB after ten store-days (peak 562);
  256 MiB heap under a 768 MiB limit 417.1 MiB (peak 471), no out-of-memory kill. Table in ADR 011.
- In Compose after the day (two runs): Kafka 378–523 MiB (peak 394–550), agent 83–155 MiB.
- The image: 413.7 MB before Kafka, 567.2 MB with it (native libraries for 32 platforms), 366.3 MB
  for its own platform (`docker image inspect`, arm64).
- Probe of the parser (`dotnet fsi`, 1,000 rows, a quote never closed in row 10): 9 stored, rows
  10–1,000 in one quarantined row of 68,379 characters. Real UCI export (Python `csv`): 1,067,371
  rows, 0 line breaks in a field, 15,490 fields with a comma, longest line 122 bytes. A parser per
  line: 1,228 ms warm for 200,000 lines, against 572 ms for one parser per file.
- Tests: .NET 173 → 194 (+21), Python 62; no vulnerable packages. 13:33 EST.
- `python3 -I tools/mutate.py "$PWD" csv connector outbox sender kafka-setup scheduling options`
  (13:22–13:28, B1 again at 13:29): 85 bugs, 85 caught, 29 new.
- `python3 -I tools/run_agent.py "$PWD"`: 22/22 at 13:14, 13:17 and 13:19. 12,151 events in Kafka,
  0 sent twice; the unclosed quote cost 1 row of 6; the long line arrived whole in 31 parts.
- `python3 -I tools/docker_check.py "$PWD"` (13:30–13:33): 20/20, 12,111 events in the topic once.

### Learned

- Kafka never splits a message: one over the limit is refused. Splitting is the application's job.
- librdkafka gives a message too big for its limit and a batch the broker refused the same error
  code, so an error from Kafka cannot condemn one event.
- A package with native code carries every platform's copy; publishing for one platform dropped
  201 MB.
- Kafka's default logging writes hourly files it never deletes; in a read-only container they would
  live in memory.
- Alpine's `test -w` reads the permission bits and ignores a read-only mount. A real write tells.

### Broke, and how it was fixed

- One unclosed quote swallowed the rest of the file (since item 3a; the tests only ever put it in
  the last row). Fixed by ADR 012, with a test for a bad quote mid-file.
- Kafka read-only: the start script stopped ("file not writable") because a tmpfs belongs to root;
  mounted as Kafka's user. `docker_check.py`'s read-only check failed on a read-only image (Alpine's
  `test -w`); it now tries a real write.
- `run_agent.py`'s first attempt: its broker stopped 2 s after starting, cause not captured; eight
  starts in a row did not repeat it. A negative result: the broker now listens on fixed ports below
  Linux's ephemeral range, and a failure prints the broker's errors.
- Mutation B1's pattern no longer matched the new indent and did not build; fixed, then caught.

---

## Sat Nov 28, 2026 (night) — the outbox needs a local disk; a crash now ends the container

### Built

- `Outbox`: before writing anything, asks the operating system what disk the state folder is on
  (.NET's `DriveInfo`) and starts only on a fixed disk. Refused: a network share (SQLite's file
  locking is unreliable there and the database can be corrupted), memory (gone after a restart), a
  filesystem .NET does not recognise, a removable disk. The startup line names it: `on ext4 (Fixed)`.
- `compose.yaml`: `init: true`, so Docker's init is PID 1 and a crash ends the container.
- `docker_check.py`: the durability check also wants a fixed disk; new check: the agent pointed at
  `/tmp` (tmpfs) refuses to start and its container stops. 18 checks.
- ADR 011: why SQLite and not a database server on the store PC, and the disk check. ADR 007:
  decision 4, the init. Learning notes, CLAUDE.md.

### Numbers measured (and how)

- `outbox.db` after the real run: 7.8 MB for 12,112 events and 32 ledger entries (`ls -l`; counts
  with Python's `sqlite3`, read-only).
- Tests: .NET 168 → 173 (+5: four kinds of disk refused, and the real check refusing `/dev`), Python 62.
- `python3 -I tools/mutate.py "$PWD" outbox` (00:58–00:59 EST): 15 bugs, 15 caught; B12–B15 new.
- `python3 -I tools/docker_check.py "$PWD"` (00:59–01:01): 18/18; the tmpfs start stopped with exit
  code 134 in 0.6 s. With `init: true` taken out (01:01–01:04): 17/18, and that check is the one failing.
- `python3 -I tools/run_agent.py "$PWD"` (01:04–01:05): 19/19, `on apfs (Fixed)`.

### Learned

- SQLite is for one program keeping its own data on its own disk ("competes with fopen()"); a
  database server is for many programs over a network, which is the cloud side (PostgreSQL).
- .NET's list of filesystems is broad but not complete: sshfs arrives as `fuse.sshfs`, which it does
  not recognise. Accepting only "fixed" covers what the list misses.
- PID 1 in a container ignores signals it has no handler for, and .NET ends a crashed process with
  one (SIGABRT). An init as PID 1 lets the crash end the container.

### Broke

- The first tmpfs try never ended: the container stayed "running" at 100% CPU (100.29%, `docker
  stats`) more than 3 minutes after the exception, and was never restarted. Any startup error in
  the container would have done the same; none had been run there before. Fixed with `init: true`,
  and the new check fails without it.

---

## Fri Nov 27, 2026 (night) — item 4a: the SQLite outbox; the real run stops at a crash

### Built

- `tools/run_agent.py`: when the agent exits by itself, the run stops with one FAIL, its exit code
  and the end of its log, not a FAIL for every check that needed it running.
- `src/EdgeAgent/Storage/Outbox.cs`: `outbox.db`, one SQLite database per store. Tables: `events`
  (every event, its key unique, in arrival order), `files` (the file ledgers) and `connector_state`
  (the API sync state). One transaction per read; WAL with `synchronous=FULL`; `STRICT` tables;
  schema version 1; `agent.lock` for one agent per folder. Replaces `JsonLinesSink` and the
  ledger and sync-state files.
- `IFileStore<T>` and `ISyncStore<T>` replace `IRecordSink<T>`: a connector saves a read and the
  mark that it is done in one call. `FileLedger` is now an in-memory index, rebuilt from the outbox.
- `run_agent.py` reads the outbox (Python's `sqlite3`, read-only); run 1 is killed with `SIGKILL`
  mid-read and restarted; new check: no file's events saved without its ledger entry. 19 checks.
- `docker_check.py` reads the outbox through a throwaway container (the API's pinned Python image,
  the agent's volume and user, no network); new check: WAL and `synchronous FULL` in the container.
  17 checks.
- ADR 011 accepted; ADRs 006 and 010 marked "replaced in part by 011".

### Numbers measured (and how)

- Tests: .NET 163 → 168 (+10 outbox; −3 JSON Lines sink and −2 ledger-file tests, whose code is
  gone), Python 62.
- `python3 -I tools/mutate.py "$PWD" outbox ledger connector scheduling worker options scheduling-setup`
  (22:03–22:06 EST): 64 injected bugs, 64 caught. B9 (two threads on one connection) depends on
  timing: caught in 3 runs out of 3.
- A `dotnet fsi` probe of the bundled SQLite 3.53.4: `DEFAULT_WAL_SYNCHRONOUS=2` (FULL already),
  `TEMP_STORE=1` (temporary files on disk unless `temp_store=MEMORY`).
- `python3 -I tools/run_agent.py "$PWD"` (22:07 EST): **19/19** in 56 s. Killed once 1 of 31 files
  was saved; the restarted agent read the other 30 in 6.8 s, each file once; 9,214 POS and 2,880
  cooler rows stored once each; 17 shift versions. Run 2 as before: stuck 13.5 s and failed 33.5 s
  after the link went quiet, the resent export read 17.5 s in, the cancelled shift 5.7 s after the
  API came back, 17 → 18 versions.
- Bugs put back by hand in the real run: U7 → 1 FAIL showing the exception, exit 1, in 1 s; W3 →
  2 FAIL (the export read 63.5 s in, after the poll failed at 33.5 s); B2 (two transactions) →
  **passed 3 of 3**, a negative result: each kill landed after 2–3 files, never between the two
  commits. The unit test catches B2.
- `python3 -I tools/docker_check.py "$PWD"` (22:13 EST): **17/17** in 157 s on arm64; every file
  read 65 s after start; 122.5 MiB after reading the day.

### Learned

- One transaction makes "stored" and "marked done" a single fact. The keys still absorb repeats,
  but a crash no longer creates any.
- `INSERT OR IGNORE` skips more than repeated keys; `ON CONFLICT (key) DO NOTHING` skips only those.
- A random kill rarely lands in a window a few milliseconds wide; a test that fails part-way on
  purpose hits it every time. The real run finds wrong assumptions; the test proves the transaction.

### Broke, and how it was fixed

- Nothing in the code: it built, passed and survived the mutations first time. The weak spot found
  is the real run's blind spot for B2 (above); it is recorded in ADR 011 rather than hidden.

---

## Fri Nov 27, 2026 (evening) — a test clean-up, and the real run becomes a CI check

### Built

- Test clean-up: read every group of tests whose names suggested overlap. Two removed, their one
  unique assertion each moved to the test that covered the rest
  (`A_failed_poll_is_logged_and_the_agent_keeps_ticking`, `Simulated_cooler_files_are_read_with_nothing_quarantined`);
  one renamed, because it tests a content-type check its neighbour does not
  (`An_answer_not_labelled_as_JSON_is_refused`); one Python test cut to its half that nothing else
  covers (`test_the_rota_depends_on_the_seed`). The rest test different branches or the two sides
  of a boundary.
- `tools/run_agent.py` checks instead of printing: 18 PASS/FAIL checks, exit code 1 on any FAIL,
  waits on events rather than fixed sleeps. Run 2 now hangs the API's link (a socket that accepts
  and never answers) past the 30 s total timeout, cancels a shift and resends a till export during
  the hang, then brings back a fresh API.
- CI's third job, "Real run through an API outage", runs it on every push.
- Polly's timeout events are logged as warnings (`SchedulingSetup.TimeoutsAreWarnings`); test
  `Timeouts_are_warnings_so_one_failed_poll_is_one_error`, mutation U8. ADR 010 updated.

### Numbers measured (and how)

- Tests: .NET 164 → 163 (−2 duplicates, +1 for the timeout logging), Python 62 → 62.
- `python3 -I tools/mutate.py "$PWD" worker sensor-parser timestamps scheduling scheduling-api connector scheduling-setup`
  (17:47–17:56 EST): every injected bug caught, U8 included, so the removed tests guarded nothing
  the others do not.
- `python3 -I tools/run_agent.py "$PWD"` (18:05 EST): **18/18**. Stuck 13.4 s and failed 33.5 s
  after the link went quiet; the export dropped mid-hang read 4 s after it landed; the cancelled
  shift arrived 6.6 s after the API came back; 1 error for 1 failed poll. Same result in a clean
  copy of the repo (no `.venv`, no state), as CI runs it.
- The real run's own teeth, bugs put back by hand: U7 (startup crash) → 16 FAIL, exit 1; W3 (one
  source stalls the rest) → 2 FAIL, exit 1.

### Learned

- A quiet link is a different outage from a refused one: only timeouts end the wait.
- Count errors, not just failures: one outage had logged four errors.
- Break the check, not only the code (see Broke).

### Broke, and how it was fixed

- The first real run with checks failed one: 4 errors for 1 failed poll (Polly logs every timeout
  as an error). Fixed in the agent, not by loosening the check.
- With W3 put back, all 18 checks still passed: the resent export was dropped before the hang began
  and read on the tick before it. Now it is dropped once a poll is visibly stuck; W3 fails.
- With U7 put back, the script crashed with a Python traceback instead of reporting FAIL, and
  waited 120 s for an agent already dead. It now keeps the crash log and stops waiting when the
  agent exits.

---

## Fri Nov 27, 2026 — grown files, and item 3e: the scheduling API and a REST connector

### Built

- Grown files store only their new rows: the ledger keeps a fingerprint of the part already stored
  (`StoredPrefix`). ADR 009.
- `sim/schedule.py` (a store's rota with call-outs) and `sim/scheduling_api.py`: a standard-library
  REST API with expiring tokens, keyset paging, `updated_since`, 429s with `Retry-After`, injected
  503s, and a re-read of its data when it changes. `sim.run` now writes `data/out/systems/`.
- `src/EdgeAgent/Scheduling/`: `Shift` and `ShiftMapper`, `SchedulingTokens` and
  `BearerTokenHandler`, `SchedulingConnector` (watermark, lookback, resumable cursor),
  `SchedulingSetup` (Microsoft's resilience handler, https only, no redirects, size limit). ADR 010.
- `IConnector.PollAsync`; the Worker no longer waits for a connector still busy. `Timestamps`
  shared by every source. `compose.yaml` runs the API beside the agent; `.env.example`.
- Tests: .NET 103 → 164, Python 25 → 62. `tools/mutate.py` also runs pytest targets.
- `docs/demo-plan.md`: the dashboard, the "break it" panel, API docs and an evals page, for later.

### Numbers measured (and how)

- Grown cooler log, 60 passes (`A_sensor_log_that_grows_all_day_…`): **119** readings stored;
  with the change undone for one run, **1,830**.
- `SchedulingSetupTests`: a 429 with `Retry-After: 1` waited ≥ 0.9 s while retries were set 10 ms
  apart, so `Retry-After` is honoured.
- `python3 -I tools/run_agent.py "$PWD"` (01:49 EST): the API answered 401 ×1, 429 ×3, 503 ×3; the
  agent stored 17 shifts, then exactly 1 new version after a call-out; 0 failed polls; POS 29
  files / 9,214 lines and cooler 2 files / 2,880 readings as before.
- `python3 -I tools/docker_check.py "$PWD"` (01:53 EST): **16/16**, 111 MiB, aarch64.
- CI for the 3d commit (`gh run view 45950225648`): green, 102 .NET + 1 skipped, 15/15 container
  checks on **x86_64**: the arm64/amd64 question is closed.
- `python3 -I tools/mutate.py "$PWD" <target>`, every target run against its file's final code
  (01:16–01:56 EST): **104 injected bugs, 104 caught**, the 7 mock-API ones through pytest.
- CI for the 3e commit `0141fee` (`gh run view 46073031910`, 16:55 EST): green; 62 Python,
  163 .NET + 1 skipped (the raw UCI file is not in CI); **16/16** container checks on x86_64, 122 MiB.

### Learned

- What grew with the day was storing and sending, not reading; fingerprint the part already stored.
- Ask an API only for what changed, with an overlap for late writes, and let keys absorb the
  overlap. Keyset cursors survive edits; offsets do not.
- One slow source must not stall the others (bulkhead).

### Broke, and how it was fixed

- A page limit plus the lookback could re-read the same overlap forever (a whole rota published
  at one instant). Found by a test; fixed by saving the cursor and resuming there.
- The real run: the agent aborted at startup, because the retry-settings overload throws when its
  section is missing, and every test had supplied one. Fixed, with a test of the production shape.
- The real run: POS and cooler read **0 files**, because the Worker waited for the API's retries
  before polling the next connector. Fixed by not waiting for a busy connector.
- The docs contained a literal invisible byte-order mark where the escape was meant; replaced.

---

## Thu Nov 26, 2026 — CI, and item 3d: cooler sensors through the same connector

### Built

- `.github/workflows/ci.yml`: on every push, Python tests, a simulated store-day, `dotnet test`, a
  vulnerable-package gate, and the container checks on a GitHub machine. `requirements-dev.txt`.
- `src/EdgeAgent/Csv/CsvFile.cs`: the CSV handling all parsers share. `FileDropConnector<T>`,
  `JsonLinesSink<T>`, `IConnector`: the file-drop code is no longer POS-specific.
- `src/EdgeAgent/Sensors/`: `SensorReading`, `SensorColumnMap`, `SensorCsvParser`. ADR 008.
- Store ID, time zone and state folder are agent settings (`EdgeAgent:*`); each feed
  (`EdgeAgent:PosDrop`, `EdgeAgent:CoolerDrop`) has its folder and can be switched off. The Worker
  polls every connector; one failing never stops the others.
- Tests 81 → 103.

### Numbers measured (and how)

- First CI run (`gh run view 45900413266`): green in 3 min; 25 Python, 80 .NET passed + 1 skipped
  (the raw UCI file is not in git), no vulnerable packages, 13/13 container checks.
- `dotnet test`: 103 passed. `python3 -I tools/mutate.py "$PWD"`: **64 injected bugs, 64 caught**.
- `python3 -I tools/run_agent.py "$PWD"`: POS 29 files / 9,214 lines; cooler 2 files / 2,880
  readings; 0 quarantined; exit 0; a restart read nothing.
- `python3 -I tools/docker_check.py "$PWD"`: **15/15**, all 31 files ~62 s after start, 99 MiB.
- The faulted cooler's peak, 17.01 °C, arrived as an ordinary reading (checked from the host
  against the answer key; the agent cannot see it).

### Learned

- What made file drops safe was about files, not tills, so it is shared; what "bad" means is about
  the data, so it stays per feed. For sensors, an extreme value is the news.
- `DateTimeOffset` equality compares instants, so a "converted to UTC" test must check the offset.

### Broke, and how I fixed it

1. **macOS `sed` ignored `\b`**, so a rename silently did nothing; a `grep` afterwards caught it.
2. **The source held an invisible byte-order-mark character**, so a mutation pattern did not match;
   the script stopped instead of skipping it. Now written as `'\uFEFF'`.
3. **The UTC-conversion test passed without conversion** (mutation X7 survived it). Now also
   asserts the offset is zero.
4. **The Docker daemon had stopped** by the time of the container check; restarted Docker Desktop.

---

## Wed Nov 25, 2026 (evening) — item 3c: the agent in Docker, locked down

### Built

- `compose.yaml`: the agent with `data/out/feeds` read-only at `/feeds` (`truth/` not mounted), a
  named state volume, a read-only image filesystem, no capabilities, no new privileges, no ports.
  The Dockerfile creates the state folder owned by the non-root user. ADR 007.
- `tools/docker_check.py`: 13 checks from a clean volume.
- Default settle time 30 s → 20 s.

### Numbers measured (and how)

- `python3 -I tools/docker_check.py "$PWD"`: **13/13 pass**. 29 files and 9,214 rows read ~65 s
  after start; uid 1654; exit code 0 on stop; a restart read nothing. Memory 41–84 MiB
  (`docker stats`). Docker Desktop has 4,093,980,672 bytes of memory (`docker info`).
- Each of the three main guarantees broken on purpose with a Compose override (answer key mounted,
  feeds writable, image writable): **3/3 caught**; the unmodified file holds all three.

### Learned

- Absent beats hidden: a folder that is not mounted cannot leak, whatever the agent's settings say.
- A non-root user already cannot write root's folders, so "is the image read-only?" must be probed
  where that user normally can write (its home), or the check proves nothing.

### Broke, and how I fixed it

1. **Files waited a third tick** in Docker: the settle time equalled the tick, and a tick a few
   milliseconds early did not count. Default settle lowered below the tick.
2. **The read-only-image check passed with the protection off** (it probed `/app`). Now probes
   `/home/app`, and was seen failing when `read_only` was switched off.
3. **My first wait for the container was too short**: it included the image build, so I looked
   after two ticks and briefly suspected a hang. The ledger showed the files read on tick 3.

---

## Tue–Wed Nov 24–25, 2026 — item 3b: the file-drop connector, wired into the Worker

### Built

- `src/EdgeAgent/FileDrop/`: `DropFolderScanner` (ready = unchanged for the settle time and ending
  in a newline; links refused; zero-byte entries never opened), `FileLedger` (append-only record of
  each file's outcome), `PosFileDropConnector` (read once → fingerprint → parse → store → ledger),
  `JsonLinesPosSink` (stand-in store until item 4), `PosDropOptions` (settings, checked at startup).
- The Worker polls the drop folder on every tick; a failed poll is logged and retried.
- Quarantined rows now carry a key. ADR 006. `tools/mutate.py` and `tools/run_agent.py`.
- Tests 25 → 81 (.NET). Python unchanged at 25.

### Numbers measured (and how)

- The real agent on the seed-1 store-day (`python3 -I tools/run_agent.py "$PWD"`): **29 files,
  9,214 lines, 0 quarantined**, exit code 0 on SIGTERM; a restart read nothing again. The 9,214
  matches a newline count that does not use the parser.
- Mutation testing (`python3 -I tools/mutate.py "$PWD"`): **50 injected bugs, 50 caught**.
- Probes on this Mac (`dotnet run` on small programs): a link to a file is listed with its target's
  size; a named pipe and `/dev/null` both report `Normal`, 0 bytes; a dangling link reports the
  length of its own path. A second open of a `FileShare.None` file fails.
- All 31 simulator CSVs and the UCI file end with a newline (`tail -c 1 | xxd`).

### Learned

- "Move to archive" and "mount read-only" cannot both hold; a ledger in the agent's own folder
  replaces moving.
- A row cut inside its last field can still parse. Only "ends with a newline" catches it.
- The ledger saves work; the idempotency keys prevent double counting. When unsure, re-read.

### Broke, and how I fixed it

1. **The mutation harness reported every bug as surviving**: its regex read the runner's output
   wrongly (twice: name order, then theory names with spaces). Fixed by checking one mutation by
   hand first.
2. **A script edit was refused while the run that needed it went ahead** in the same batch, so the
   ledger mutations silently did not run. Now: re-read, write, confirm, then run.
3. **A privacy scan passed because it scanned nothing** (zsh does not split `$files`). Re-run with
   a check that every file was read.
4. **`if (false)` mutations did not compile** (warnings are errors), and CA1416 rejected a
   Unix-only test call until it was marked `[UnsupportedOSPlatform("windows")]`.

---

## Mon Nov 23, 2026 (night) — item 3a: reading a POS file; an answer-key leak closed

### Built

- `src/EdgeAgent/Pos/` — `PosLine` (the canonical sale line), `PosColumnMap` (column names from
  configuration), `PosCsvParser` (one file in; lines, quarantined rows with reasons, or a whole-file
  rejection out). ADR 005 records the choices.
- `tests/EdgeAgent.Tests/PosCsvParserTests.cs` — 23 test cases, including the real UCI export.
- The simulator's `manifest.json` moved out of `feeds/` to beside the answer key, and the feeds
  test became an allowlist: only POS and sensor CSVs with the real headers may exist there.
- `data/raw/melbourne-pedestrian/` deleted. `CLAUDE.md` commands section filled in.

### Numbers measured (and how)

Real UCI export, 1,067,371 rows (`dotnet test`; the tally prints with
`tests/EdgeAgent.Tests/bin/Debug/net10.0/EdgeAgent.Tests -method "*Real_uci_export*" -showLiveOutput`):
**1,067,366 accepted, 5 quarantined**, all "'Price' is negative" (bad-debt adjustments). Python's
`csv` module independently counts 5 negative prices. 8.0 s.

Mutation testing: 9 parser mutations (zero quantity accepted, returns quarantined, file name in the
key, repeat counter dropped, no length prefix, lenient UTF-8, byte-order mark kept, bad row
silently dropped, negative price accepted): **all 9 caught**. 3 leak mutations on the simulator
(manifest back in feeds, answer key disguised as a POS file, a hidden fault column on the
sensors): **all 3 caught**.

### Learned

- Blocklists miss what you did not think of. "No file named incidents.json" let a manifest sit in
  the feeds; "only these files, with these headers" would not.
- Check a library's release history before adding it. CsvHelper 34 is a rewrite from 2026-10-28.
- "Nothing lost" is not enough on real data: quarantining every return also loses nothing. The
  real-data test now pins the exact outcome.

### Broke, and how I fixed it

1. **A simulator manifest sat inside `feeds/`**, describing how faults are built. Moved beside the
   answer key; allowlist test added.
2. **The real-data test first checked only that every row was accounted for**, which would pass even
   if every return were quarantined. It now asserts exactly 5 quarantined, all for negative price.

---

## Mon Nov 23, 2026 (later) — dunnhumby in; two tests that could not fail

### Built

- `sim/profiles/fit_dunnhumby.py` → `dunnhumby_complete_journey.profile.json`, 6.6 KB of counts.
  The raw files had landed in `data/`, which is not git-ignored (817 MB); moved to
  `data/raw/dunnhumby-complete-journey/`, confirmed with `git check-ignore`.
- The generator now samples lines per basket, units per line and checkout hour from the measured
  histograms. This replaces the flagged basket assumption, an unflagged `randint(1, 3)` for units,
  and the Melbourne footfall curve (its script and profile removed; in history at `4b6e982`).
- Tests 21 → 24. Rate tests moved to a ten-store-day fixture with bands set from the standard
  error; `SIM_TEST_SEED=<n>` reruns them on any seed.
- ADR 003 revised. `CLAUDE.md` checklist gains "Break it on purpose".

### Numbers measured (and how)

dunnhumby, `.venv/bin/python -I sim/profiles/fit_dunnhumby.py data/raw/dunnhumby-complete-journey`:
2,595,732 rows; **251,552 grocery baskets** after removing fuel, till adjustments and rows with no
department. Lines per basket: median **5**, p90 26, p99 59, single-line **14.7%** (the assumption
had median 9, single-line 0.5%). Units per line: one unit **80.2%**. Checkout peak **17:00** on
weekdays and weekends (Melbourne footfall: 13:00). Zero-quantity rows 0.557%, non-positive sales
value 0.726%.

Seed 1, one store-day (`python -m sim.run --seed 1 --date 2026-11-23`), superseding the output
figures in the entry below: 29 POS files, **9,214 rows**, 864 baskets, median 5 lines. Unit price
median 2.08, p90 5.21 (UCI: 2.10, 7.95). The incident file and sensor files are byte-identical to
before (`cmp`), because incidents use their own random stream.

Defect rates over ten store-days (`--stores 10`, 89,084 rows), the sample the tests now use:

| Defect | Generated | Real UCI export |
| --- | --- | --- |
| Missing `Customer ID` | 21.866 % | 22.767 % |
| Negative `Quantity` | 2.052 % | 2.150 % |
| Cancellation rows | 1.749 % | 1.826 % |
| Exact duplicate rows | 1.234 % | 1.137 % |
| Non-positive `Price` | 0.556 % | 0.582 % |
| Blank `Description` | 0.397 % | 0.411 % |
| Non-numeric `StockCode` | 0.601 % | 0.571 % |

Mutation testing: seven plausible bugs injected one at a time (basket weights ignored, units back to
`randint(1, 3)`, weekday/weekend swapped, raw counts used as cumulative weights, Saturday as a
weekday, the old double count, a zeroed defect rate). **All seven caught**, each by the test that
owns it. Over 20 seeds the negative-quantity test fails correct code **0/20** times and catches the
double count **20/20** times.

### Learned

- A test band has to be narrower than the distance to the bug it guards, and that distance has to
  be several standard errors of the sample. One store-day was too small a sample.
- Separate random streams paid off: redrawing every basket left the answer key byte-identical.
- Fuel quantities up to 89,638 are valid sales. A "quantity must be under N" rule would quarantine
  every one.
- "A representation of" needs checking: dunnhumby uses it for real anonymised data and for dummy
  data. The user guide settles which.

### Broke, and how I fixed it

1. **The negative-quantity test could not catch its own bug.** With the double count re-injected,
   all 24 tests stayed green: the entry below says "a regression test asserts the total", but its
   1.6× band on one store-day admitted 3.4%. Cancellations come a basket at a time, so one large
   cancelled basket swings the rate. Now ten store-days and a 30% band.
2. **Two tests failed when unrelated code changed.** The busiest-hour test counted rows, so
   basket-size noise moved its peak. It now counts baskets, on ten store-days.
3. **A code comment quoted single-run price figures** that went stale on the next change. It now
   points here instead.

### Pending

- The fitting script itself has no test; its output is checksummed and reviewed instead.

---

## Mon Nov 23, 2026 — catch-up item 2 complete: the generator

### Built

- `sim/incidents.py` — the incident label schema, written **before** any alert rule. Three separate
  timestamps per incident (`started_at`, `detectable_at`, `ended_at`) plus disclosed benign
  excursions. ADR 004 explains why each exists.
- `sim/run.py` — the generator. `--seed`, `--date`, `--stores`, `--out`. Writes POS exports on the
  real UCI column shape and per-minute cooler readings, and injects two labelled faults.
- `sim/tests/test_generator.py` — 21 tests covering reproducibility, label integrity and defect
  rates.
- ADR 004 (incident label schema). ADR 003 extended with the Kaggle/Instacart finding, Open Food
  Facts' share-alike problem, and where real data is used directly.
- `CLAUDE.md` — new "Writing style for every document" section; the ADR template and the three
  existing ADRs reworded to match.
- `docs/learning-notes.md` trimmed 4,195 → 3,757 words, and a new section on licence share-alike.

Separation that matters: feeds go to `data/out/feeds/`, the answer key to `data/out/truth/`. The
agent is only ever pointed at `feeds/`, and a test asserts the truth file is not reachable from it.

### Numbers measured (and how)

One store-day, `python -m sim.run --seed 1 --date 2026-11-23`: **29 POS files** (30 scheduled,
1 deliberately missing), **10,035 rows**, **862 baskets**, **2,880 cooler readings** (2 coolers at
60-second intervals), 2 labelled incidents, 8 benign excursions.

Generated defect rates against the rates measured on the real UCI export:

| Defect | Generated | Measured in real export |
| --- | --- | --- |
| Missing `Customer ID` | 23.568 % | 22.767 % |
| Negative `Quantity` | **1.963 %** (was 3.358 % before the fix below) | 2.150 % |
| Cancellation invoices | 1.508 % | 1.826 % |
| Exact duplicate rows | 1.156 % | 1.137 % |
| Non-positive `Price` | 0.518 % | 0.582 % |
| Blank `Description` | 0.359 % | 0.411 % |
| Non-numeric `StockCode` | 0.468 % | 0.571 % |

Basket size median 9.0, mean 11.6, p90 23, max 81 — matching the flagged assumption, not a
measurement, until dunnhumby arrives. Unit price median **2.11** against UCI's measured 2.10;
p90 **5.31** against UCI's 7.95, a deliberately thinner tail because our catalogue is groceries and
UCI's is giftware. Recorded in the code rather than smoothed over.

Cooler fault: began **11:47**, first reading at or above 5 °C at **12:04** — **17 minutes** in which
no rule could possibly have detected it. Peak 17.01 °C, 133 minutes above the limit. This gap is the
reason `detectable_at` exists.

Arrival curve: at one store (862 baskets) the largest hourly deviation from the fitted curve was
**4.50 pp**; pooled across 25 stores (21,666 baskets) it fell to **0.91 pp**. A 25× increase in
sample giving a ~5× reduction is 1/√n, which is what confirmed the deviation was sampling noise
rather than a bug — `python -m sim.run --seed 42 --stores 25`.

### Learned

- **A test that reads its target from the code it is testing asserts nothing.** See below.
- Mutation testing is cheap and worth doing on anything that produces ground truth: break the code
  deliberately, confirm a test fails, restore.
- `detectable_at` must be read back out of the emitted data, not computed from the model. If it were
  modelled, changing the sensor noise would silently invalidate every time-to-detect figure.
- Deliberately leaving real-but-benign threshold breaches unlabelled is what makes precision a real
  measurement. Without them, "alert on any reading ≥ 5 °C" scores perfect precision.

### Broke, and how I fixed it

1. **Negative quantities were double-counted.** I applied the measured 2.150 % negative-quantity
   rate on top of cancellation invoices, which already force negative quantities — producing
   3.358 %. In the real export the negatives *are* mostly the cancellations: 2.150 % negative and
   1.826 % cancellation rows leaves only 0.324 % negative for other reasons. Fixed by deriving the
   independent rate as the difference. Now 1.963 %. A regression test asserts the total against the
   profile.
2. **One of my own tests was a tautology.** The defect-rate test read its target from `DEFECTS` in
   `sim/run.py` — the same constant it was checking — so zeroing a rate in the code moved the target
   with it and the test still passed. Found by mutation testing: setting `blank_description` to 0.0
   left all 19 tests green. Fixed by reading targets from the committed profile JSON and adding a
   test that the code's constants equal the measured profile. The same mutation now fails two tests.
3. **`minutes_above_limit` counted every breach in the day**, including scheduled defrosts unrelated
   to the fault, overstating the at-risk window as 151 minutes. Fixed to count only from the fault's
   start until it recovers below the limit: 133 minutes.
4. **An unguarded `next()`** would have crashed with `NoneType` if an injected fault never crossed
   the limit. Replaced with an explicit assertion naming the cause.

### Pending

- dunnhumby "The Complete Journey" registration, for real in-store basket sizes. Not blocking;
  basket size is flagged as an assumption in the manifest and in ADR 003.
- Chaos cases for item 3 (half-written file, renamed columns) belong in the connector's tests, not
  the generator.

---

## Sun Nov 22, 2026 — catch-up item 2 (in progress): the simulator's data foundation

### Built

- `sim/profiles/inspect_online_retail.py` — profiles the UCI Online Retail II dataset: structure,
  a measured defect catalogue, and candidate distributions.
- `sim/profiles/fit_arrival_curve.py` — fits a 24-bin within-day arrival curve from City of
  Melbourne pedestrian counts, weekday and weekend.
- `sim/profiles/*.profile.json` — the fitted aggregates, 2.5–2.8 KB each, each carrying a
  provenance block (source, URL, licence, attribution, rows used, date range, known limitations).
- ADR 003 — real data for shape and timing, synthetic incidents for the answer key.
- A Python virtual environment (`.venv`, git-ignored) with pandas and openpyxl.

### Numbers measured (and how)

**UCI Online Retail II** — 1,067,371 rows, 604 days, 2009-12-01 → 2011-12-09.
Downloaded zip SHA-256 `572e36277c2390fbfde10664750731e0a86f55e33470d91919085f0408e67bfb`.

| Measurement | Value |
| --- | --- |
| Timestamp resolution | **minute**, not second (60 distinct minute values, 1 distinct second value) |
| Missing `Customer ID` | **22.767 %** (243,007 rows) |
| Negative `Quantity` | **2.150 %** (22,950) |
| Cancellation invoices (`C`-prefixed) | **1.826 %** (19,494) |
| Exact duplicate rows | **1.137 %** (12,133) |
| Non-positive `Price` | 0.582 % (6,207) |
| Blank/missing `Description` | 0.411 % (4,382) |
| Non-numeric `StockCode` | 0.571 % (6,094) — `POST`, `DOT`, `M`, `BANK CHARGES`, `ADJUST`, `AMAZONFEE` |
| Lines per invoice (clean rows) | mean **26.0**, median 16, p90 53, p99 202, max 1350 |
| Unit price | mean 4.08, median 2.10, p99 18.00 |
| Hour-of-day shape | single peak at 12:00, nothing before 07:00 or after 20:00 |

**City of Melbourne Pedestrian Counting System** — CC BY 4.0, confirmed from the portal API.
Exported 81,763 rows for 4 sensors, 2024-11-23 → 2026-11-22 (the dataset is a rolling two-year
window, not "since 2009" as its description implies). CSV SHA-256
`c14593ad3cd24553870455c81e9ef894fa42de96ec2569ff1f6de94d97cb2668`.

| Curve (share of a day's footfall) | Busiest hours | Shape |
| --- | --- | --- |
| Retail sensors, weekday | 13:00, 17:00, 12:00 | broad 11:00–19:00 plateau |
| Retail sensors, weekend | 15:00, 14:00, 13:00 | later, flatter, higher overnight |
| Station sensor, weekday (**contrast, unused**) | 17:00 (12.3 %), 08:00 (10.0 %) | commuter double-spike with a midday dip |

### Learned

- **Two of my own assumptions were refuted by measurement.** Online Retail II's hourly curve being
  office-hours B2B was predicted and confirmed; its baskets averaging 26 lines (wholesale, not
  retail) was *not* predicted and killed the original plan to take basket size from it.
- **Sensor selection dominates the arrival curve.** Retail-strip sensors and a train station give
  opposite shapes. Averaging all 97 sensors would have blended them silently. The station curve is
  kept in the profile, marked unused, so the choice is auditable.
- **The best thing real data gave us was defects we would not have invented.** 2.15 % of rows have
  negative quantities because returns are legitimate business events — an obvious "quantity must be
  positive" validation rule would quarantine 2 % of real sales. You cannot separate bad data from
  unusual-but-valid data without domain knowledge.
- Merging the candidate datasets is impossible, not merely unwise: they share no join key. ADR 003
  records why, and why a generator needs distributions rather than rows.

### Broke, and how I fixed it

1. **Instacart 2017 is withdrawn.** Its dataset page returns **404** and its S3 object **403**. Its
   licence requires citing that page, so it cannot be used honestly, and a third-party re-upload
   would mean relying on someone else's licence claim. Replaced with City of Melbourne pedestrian
   counts — same CC BY 4.0 licence class, and arguably a better proxy, since it measures people
   walking past shops rather than clicking "order".
2. **Parquet cache failed** — no `pyarrow`/`fastparquet`. Switched the cache to CSV rather than add
   a 40 MB dependency used for nothing else; the cache is also inspectable that way.
3. **Guessed a sensor meaning.** I was about to treat `Bou292_T` as Bourke Street from the
   abbreviation. Checked the sensor-locations dataset instead: it is indeed Bourke Street Mall, but
   `FliS_T` turned out to be *train-station ticket barriers* and `RMIT_T` a university building,
   both of which would have poisoned the curve.
4. **A pandas deprecation warning** (`Series.dt.dayofweek`). Fixed to `day_of_week`; the fitting
   scripts now run warning-free.

### Pending

- **dunnhumby "The Complete Journey"** registration form, for real in-store grocery basket sizes —
  the one parameter no source we have can supply. Until it arrives, basket size is an explicitly
  flagged modelling assumption, not a measured number.
- Docker Desktop memory still ~4.1 GB; raise to 6–8 GB before item 4 adds Kafka.

---

## Sun Nov 22, 2026 — catch-up item 1: edge agent as a .NET Worker Service in Docker

### Built

- **Solution and projects.** `StoreBridge.slnx` (.NET 10's XML solution format),
  `Directory.Build.props` for settings shared by every project (`net10.0`, nullable reference
  types, implicit usings, warnings-as-errors, invariant globalization).
- **Edge agent** (`src/EdgeAgent/`): a Worker Service whose `BackgroundService` loop logs a
  heartbeat on a configurable interval. Settings come from `EdgeAgentOptions`
  (`HeartbeatSeconds`, default 30, `[Range(1, 3600)]`), bound from configuration and validated at
  startup so a bad value fails at boot instead of leaving a silently dead agent in a store. The
  clock is injected (`TimeProvider`) rather than read from the ambient system.
- **Tests** (`tests/EdgeAgent.Tests/`): two real behaviour tests, not placeholders — three
  heartbeats on an advancing `FakeTimeProvider`, and a clean stop when the host shuts down — plus a
  reusable `ListLogger<T>` that captures log output for assertions.
- **Container** (`src/EdgeAgent/Dockerfile`, root `.dockerignore`): multi-stage build, exact pinned
  base image tags, non-root user, exec-form entry point so the app is PID 1 and hears SIGTERM.
- **Migrated** the test project from xUnit v2 to xUnit v3 on the Microsoft Testing Platform
  (`global.json` selects the runner), and removed three dependencies.
- **Docs:** `docs/learning-notes.md`, ADR 001 (worker-in-a-container), ADR 002 (.NET 10 LTS and
  xUnit v3).

### Numbers measured (and how)

| Measurement | Value | How |
| --- | --- | --- |
| Test suite | 2 passed, 0 failed, **0 warnings** | `dotnet test`; warnings-as-errors means a warning would have failed the build |
| Test suite duration | ~0.7 s total | `dotnet test` summary; the behaviour under test spans 90 simulated seconds, driven by `FakeTimeProvider` |
| Final image size | **363 MB** on disk (arm64) | `docker images storebridge-edge-agent:dev` |
| Runtime base image | **83 MB** compressed | MCR registry manifest, `runtime:10.0.15-noble-arm64v8`, summed layer sizes |
| SDK base image | **337 MB** compressed | same method, `sdk:10.0.404-noble-arm64v8` — so the multi-stage build removes ~254 MB from every store's pull |
| Container user | `uid=1654(app)`, non-root | `docker run --rm --entrypoint id storebridge-edge-agent:dev` |
| Container OS | Ubuntu 24.04.5 LTS | `cat /etc/os-release` inside the built image — verified, not assumed |
| SDK present in final image? | **No** | `/usr/share/dotnet/sdk` does not exist in the runtime image |
| Heartbeat interval honoured | 2.000 s apart | ran with `-e EdgeAgent__HeartbeatSeconds=2`; log timestamps 17:07:18.151 / :20.151 / :22.151 — proves configuration crosses the container boundary with no rebuild |
| **Graceful shutdown** | **exit code 0**, under 1 s | `docker stop` then `docker inspect --format '{{.State.ExitCode}}'` |
| Vulnerable dependencies | none | `dotnet list package --vulnerable --include-transitive` |

### Learned

- `TimeProvider` + `PeriodicTimer` + `FakeTimeProvider` is the .NET equivalent of `freezegun`:
  90 seconds of behaviour verifies in milliseconds.
- Container exit codes are readable: `0` clean, `143` (128+15) killed by SIGTERM, `137` (128+9)
  killed by SIGKILL after ignoring SIGTERM for the grace period.
- `.NET 10 LTS` and `.NET 11 STS` currently share an end-of-support date (2028-11-14), so the usual
  "LTS lasts longer" argument does not apply right now. ADR 002 records the real reasons.
- The .NET SDK and runtime container images use **different version lines** — `sdk:10.0.404-noble`
  pairs with `runtime:10.0.15-noble`. There is no `sdk:10.0.15`.

### Broke, and how I fixed it

1. **`dotnet sln add` failed**: "Could not find solution or directory `StoreBridge.sln`". .NET 10's
   `dotnet new sln` emits **`StoreBridge.slnx`**, the new XML format. Targeted the right file.
2. **Build error CS1061**, `ValidateDataAnnotations` not found. The method lives in a separate
   package; added `Microsoft.Extensions.Options.DataAnnotations`.
3. **Both tests failed with 0 heartbeats** — the significant one. Isolated it with a throwaway
   probe: `FakeTimeProvider` and `PeriodicTimer` each worked alone, and the worker only ticked when
   a delay preceded the first clock advance. **Root cause:** the worker logged "started" *before*
   constructing the `PeriodicTimer`, so the test advanced the clock while no timer was registered —
   and advancing a `FakeTimeProvider` with no registered timer is a **silent no-op**. **Fixed in the
   production code, not the test:** arm the timer first, then log, which also makes that log line
   truthfully mean "now ticking". The test uses it as a start barrier. Rejected the alternative of
   putting a sleep in the test.
4. **An invalid shutdown test.** `timeout` is not installed on macOS by default, so the first
   attempt stopped the container 91 ms after launch, before the host had installed its signal
   handler — exit code **143**. Re-ran with a polling wait and got the real result, exit **0**. The
   accidental 143 is a useful illustration of what the failing version looks like.
5. **A guessed package version.** I wrote `Microsoft.Extensions.TimeProvider.Testing 9.10.0` from
   memory without checking. Caught it, queried the NuGet index, and pinned the verified 10.11.1.
   This is why "verify, never guess" is now rule 1 in `CLAUDE.md`.

### Shipped

- Committed as `3e24edf` and pushed to a **private** repository on the personal GitHub account.
  Verified from the remote (not locally): 23 files, visibility PRIVATE, default branch `main`,
  not a fork, and no private file present. Goes public once item 2 lands.
- Git identity set to the GitHub `users.noreply` address, so the real address never appears in a
  public commit log. The skeleton commit was amended to replace the OS-invented
  `user@hostname` address; nothing had been pushed, so the rewrite was safe.
- Toolchain upgraded to SDK 10.0.404 / runtime 10.0.15 (10.0.15 is a security patch) and the
  previous SDK and runtime removed. Cold rebuild and full test suite verified afterwards.

### Decisions pending (nothing acted on)

- **Datasets for item 2.** Researched against primary sources, nothing downloaded. Proposal:
  *UCI Online Retail II* (CC BY 4.0) for basket size and within-day timing dispersion; *Instacart
  2017* for the grocery hour-of-day curve only; *FDA Food Code* for the 41 °F cooler threshold so
  the alert rule cites a public basis. Incidents stay simulator-injected, because they are the
  answer key the alert evals grade against. Commit fitted aggregate parameters only, never raw
  data. To be recorded as ADR 003 when item 2 starts.
- **Docker Desktop memory** is currently ~4.1 GB. Needs raising to 6–8 GB before item 4 adds Kafka
  and item 5 adds PostgreSQL.
- **SDK pinning** in `global.json`, when CI is set up, so the build machine cannot drift from the
  laptop.

---

## Sun Nov 8, 2026 — the plan

- **Built:** no code. The plan: what the project is for, its scope in tiers (Must, Should, Could,
  Won't), the stack with a reason for each part, the engineering rules (outbound only, never lose
  or duplicate an event, never drop bad data silently), the security checklist, and how the work
  is done (small steps, a test with every change, an ADR for every decision). The first commit
  holds it as CLAUDE.md, with this file and the ADR template (`cc78eba`, Nov 22).
- **Learned:** [fill in]
- **Broke, and how I fixed it:** nothing built yet.
- **Numbers measured (and how):** none.
- **Next step:** install the .NET 10 SDK, VS Code with the C# Dev Kit, Docker and Claude Code;
  create the repository; run a hello-world .NET 10 Worker Service in Docker. Done on Nov 22
  (`3e24edf`, the entry above).
