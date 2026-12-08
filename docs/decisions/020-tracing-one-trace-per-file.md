# 020 — Tracing: one trace per file read, from the store to the alert, in Application Insights

- **Date:** 2026-12-03
- **Status:** accepted

## Context

When an alert fires, the first questions are: which file did it come from, when did the store read
that file, when was it sent, when did the cloud store it, and which step was slow. The steps run in
different processes and places (the agent in the store, Kafka or Event Hubs, the cloud service), so
no single log can join them. OpenTelemetry is the open standard for this: a **trace** is one piece of
work across processes, made of **spans** (one step each: a name, a start, a duration and a parent).
The W3C `traceparent` value (`00-<trace ID>-<span ID>-<flags>`) carries a trace from one process to
the next.

## Decision

1. **One trace per file read**, and one per page of shifts from the scheduling API. Its spans:
   - `read file` (agent, the trace's root): connector, file name, outcome, rows stored and set aside.
     An error when the file was not read (rejected, too large, not saved).
   - `read API page` (agent): a page with shifts; a poll with nothing new makes no span.
   - `send to Kafka` (agent): one per file per batch, a child of the read. An error when Kafka did not
     acknowledge every message; the retry is a span of its own in the same trace.
   - `store events` (cloud): one per file per batch, a child of the send.
   - `raise alert` (cloud): a child of the store span of the event that raised it.
   A span names files and counts, never what a row held.
2. **The trace travels in the data.** The outbox keeps each event's read span (`events.trace`, its
   migration 4); each message carries its send span in a `traceparent` Kafka header; the cloud keeps
   its store span in `events.trace` and the raising event's in `alerts.trace` (schema 003). A batch
   sent after a restart still joins its file's trace, because the trace is in the row, not in memory.
3. **The cloud trusts no header.** It accepts only a version-00 `traceparent`, writes back what it
   parsed (flags as 01 or 00), and stores anything else without a trace. A CHECK constraint keeps any
   other text out of both tables.
4. **Spans are always made; they leave the process only when configured.** The setting
   `APPLICATIONINSIGHTS_CONNECTION_STRING` turns on Azure Monitor's exporter
   (`Azure.Monitor.OpenTelemetry.Exporter` 1.10.0, on `OpenTelemetry.Extensions.Hosting` 1.21.0).
   Without it (locally, in CI, in `compose.yaml`) nothing is sent anywhere.
5. **Exporter settings, the same in both services:** every trace kept (the exporter's default keeps 5
   a second and drops the rest, and a store's files arrive together); only spans sent: live metrics,
   standard metrics and performance counters off, and Microsoft's usage statistics off through
   `APPLICATIONINSIGHTS_STATSBEAT_DISABLED` (the option itself is internal). The instance is the store
   ID for the agent and `consumer` for the cloud, so Azure never shows a computer's name.
6. **Where spans go:** Application Insights, on a Log Analytics workspace: pay per GB, 30 days'
   retention, a daily cap of 0.1 GB (past it, Azure drops what arrives until the next day). Both are in
   `infra/storebridge.bicep`. A session ends by deleting the workspace for good (`--force`), then the
   resource group with Application Insights in it (Known limits). `az` writes the connection string
   into `.env.azure` with the keys (the command in ADR 019); the template never outputs it.
7. **The real run checks it** (`tools/run_agent.py`): in every run, each event in the outbox, the
   cloud and each alert are in the right file's trace; with `--event-hubs`, it also finds a till file's
   trace in Application Insights, `read file` → `send to Kafka` → `store events` → `raise alert`, each
   span the child of the one before.

## Alternatives considered

- **A span per event:** over 12,000 a day for each step, all saying the same thing. The file is what
  the store produces and what an engineer asks about.
- **Azure Monitor's distro** (`Azure.Monitor.OpenTelemetry.AspNetCore`): also sends logs, metrics and
  every HTTP and SQL call. More data and cost, and logs would carry text we keep out of Azure. The plain
  exporter sends only our spans.
- **An OpenTelemetry Collector between the services and Azure** (OTLP): vendor-neutral, one place to
  filter and to change backends. One more container to run; the right next step for a real fleet.
- **Jaeger or another local backend:** free, but nothing in Azure, which this slice is for.
- **Logs with a correlation ID:** joins lines, but has no timings and no parent and child; a trace has
  both, and Azure draws it.
- **Keeping a share of traces (sampling):** a store-day is about 50 traces; keeping all costs little,
  and the daily cap bounds it.

## Why (the short version)

A trace answers "where did this alert come from, and which step was slow" in one view across the store
and the cloud. Carrying the trace in the outbox row and the Kafka header means it survives a restart and
crosses any broker. Sending only spans, and only when told to, keeps the cost and the data small.

## Real-life example

A parcel's tracking number: every depot scans the same number, so the whole journey shows on one page
with the time at each depot. The `traceparent` is the tracking number; each scan is a span.

## Consequences

**Prices** (Azure Retail Prices API, North Central US, checked 2026-12-03): Log Analytics ingestion
$2.76 per GB after the first 5 GB a month, which are free; retention past the included days $0.12 per
GB a month. What the spans cost: nothing billed (Cost Management, the same two reads as ADR 019:
no Log Analytics or Application Insights meter); about 309 KB is well inside the free 5 GB.

**Measured** (2026-12-03, from a laptop in the eastern US):

- `dotnet test` (02:07–02:08 EST): 385/385. `tools/mutate.py` trace targets (02:10–02:11 EST): 24 of
  24 planted bugs caught; the two real-run trace targets (02:29–02:39 EST): both caught.
- `run_agent.py "$PWD"` (02:24–02:28 EST): 47/47. 12,261 events, each in its read's trace: 42 file
  reads in 42 traces, 5 pages of shifts in 5 more; in the cloud, 95 store spans in those 47 traces;
  each of the 6 alerts in the trace of the event that raised it.
- `run_agent.py "$PWD" --event-hubs .env.azure` (02:40–02:47 EST): 42/42. The trace of
  `pos_bad_quote.csv`: `read file` 3.5 ms → `send to Kafka` 1,713.5 ms → `store events` 325.3 ms →
  `raise alert` 230.6 ms, each the child of the one before. The run found it 131 s after it began
  looking. The agent appears as `storebridge-edge-agent` / `STORE-001`, the cloud as
  `storebridge-cloud` / `consumer`.
- In the workspace after the run (Log Analytics query, `estimate_data_size`): 394 spans (230 in
  `AppDependencies`: the agent's and the alerts'; 164 in `AppRequests`: the cloud's store spans), plus
  36 rows of `_APPRESOURCEPREVIEW_` in `AppMetrics`, one per export, holding the service's name,
  instance and SDK version. About 309 KB in all, 0.3% of the daily cap.
- From a span's start to its arrival in the workspace (`ingestion_time()`): median 88 s, 90% within
  155 s, the longest 180 s. Some arrived only after a later process of the same service had started:
  the exporter keeps what it could not send in `$TMPDIR/Microsoft/AzureMonitor/` and sends it later.
  Those folders were empty after the run.
- Application Insights stores the sender's IP blanked (`::`) but keeps the city, region and country it
  maps to.

**Known limits:**

- Spans not yet exported when a process is killed with SIGKILL are lost (the exporter batches in
  memory), and spans kept on disk wait for the next process of that service. The traces stored in the
  outbox and the tables are never lost.
- The sender's city, region and country are kept with every span (above). For a store that is no
  secret; for a laptop it is, so the workspace is deleted for good at the end of each session.
- Anyone with the connection string can write spans to this Application Insights; ingestion with an
  Entra ID identity (and local auth off) would fix that, with per-store identity (ADR 019).
- That the usage statistics are off is not observed: it would need a proxy between the exporter and
  Azure.
- Deleting the resource group soft-deletes the workspace for 14 days, and its name stays reserved
  (Microsoft Learn, "Delete and recover a Log Analytics workspace"); after the Dec 3 delete,
  `az monitor log-analytics workspace list-deleted-workspaces` listed it. The template names it the
  same each time, and the next create (2026-12-05, 01:32–01:37 EST, 5 min 2 s) recovered it: created
  2026-12-03T06:53:56Z, with all 394 of Dec 3's spans, each with its city. So deleting the group hides
  the spans for 14 days; it does not erase them. A session now ends with
  `az monitor log-analytics workspace delete --force` first, which removes the workspace without
  recovery and frees its name (the Azure CLI's help), then the group's delete (CLAUDE.md, "Commands").
