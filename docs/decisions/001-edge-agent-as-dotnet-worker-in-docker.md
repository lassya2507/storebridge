# 001 — Run the edge agent as a .NET Worker Service in a container

- **Date:** 2026-11-22
- **Status:** accepted

## Context

The agent runs *in the store*, on whatever back-office PC exists, on a connection that drops. It
has to start on boot, run unattended for months, and be installable by someone who is not a
developer. Two project rules constrain it hard: **outbound connections only** (store IT should
never have to open an inbound port) and **never lose or duplicate an event**, which later means
holding unsent events in a local outbox.

The agent also has to be the same artifact in three places — a laptop, CI, and a shop — or the
"works on my machine" problem becomes the customer's problem.

## Decision

A .NET Worker Service (a `BackgroundService` loop inside the generic host) packaged as a Linux
container image, built multi-stage, running as a non-root user, shutting down gracefully on
SIGTERM.

Concretely: build on `mcr.microsoft.com/dotnet/sdk:10.0.404-noble`, ship on
`mcr.microsoft.com/dotnet/runtime:10.0.15-noble`, both pinned to exact patches.

## Alternatives considered

- **A Windows Service.** Store back-office PCs often do run Windows, so this is the obvious
  choice. Rejected because installation and upgrade become per-machine MSI work, the dev loop is
  Windows-only, and nothing carries over to the cloud deployment. A container runs on Windows via
  Docker Desktop anyway.
- **A scheduled task / cron job.** Simplest possible thing, and genuinely adequate *if* the only
  job were "read a folder every five minutes". Rejected because a process that exits between runs
  cannot hold an in-memory queue, cannot keep a persistent MQTT subscription, and gives us no
  natural place for the outbox drain loop. The failure modes also get worse, not better: two
  overlapping runs double-process a file.
- **A cloud function (Azure Functions, Lambda).** Rejected on the central constraint: it lives on
  the wrong side of the network. Reaching a store's file share or sensor broker from the cloud
  requires inbound access into the store, which is the one thing we promised not to need.
- **Alpine as the runtime base.** Smaller. Rejected because Alpine uses musl rather than glibc, and
  `Microsoft.Data.Sqlite` (needed at item 4) ships native `e_sqlite3` binaries where glibc is the
  better-trodden path. Not worth debugging a native-library mismatch to save tens of megabytes.
- **`noble-chiseled` as the runtime base.** Smaller again and has no shell at all, which is a
  genuinely better security posture. Deferred deliberately: while the image is still changing, being able
  to open a shell inside the image to see what is there is worth more than the megabytes. Switching
  is a one-line change and gets its own ADR, with the size difference measured.

## Why (the short version)

The agent sits inside someone else's building, so it only ever dials out — that single constraint
rules out anything cloud-hosted and anything needing an inbound port. It has to stay resident
rather than wake up periodically, because it holds unsent events in a local outbox and keeps live
sensor subscriptions. So: a long-running worker process, shipped as a container so the thing I test
on a laptop is byte-identical to the thing running in a shop. Multi-stage build so no compiler and
no source code end up on a store PC — 83 MB to pull instead of 337 — and non-root so a compromise
doesn't own the box. The test that mattered wasn't "does it log" but "does `docker stop` give exit
code 0", because the outbox guarantee depends on stopping between units of work rather than being
killed mid-write.

## Real-life example

A supermarket self-checkout lane, or a card terminal in a café: it dials out to the payment network
on a schedule, queues locally when the line drops, and no bank ever asks the café to open a
firewall port inbound. Store-side software that insists on inbound access does not get deployed.

## Consequences

**Easier:** one artifact for laptop, CI, store and cloud. Later items (connectors, mapping,
quarantine, outbox) slot into an existing host with logging, configuration and lifecycle already
solved. The chaos test for item 4 is `docker kill` plus a restart.

**Harder:** Docker Desktop becomes a prerequisite on the store PC, which is a real conversation
with store IT. Container logs need shipping somewhere, since nobody reads `docker logs` on a shop
floor. The image needs rebuilding for base-image security patches, so this wants Dependabot and a
rebuild cadence.

**What we would revisit at 500 stores:** how images get delivered and rolled back (a registry pull
per store does not scale to a flaky-connection fleet; staged rollout with automatic rollback
matters more than image size); whether the chiseled base plus read-only root filesystem becomes
mandatory; and whether one container per store is still right, or whether several stores in one
region share an agent.
