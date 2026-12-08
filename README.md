# StoreBridge (working name)

Connects messy in-store systems (checkout exports, a scheduling API, cooler sensors) to a cloud service through an outbound-only edge agent. Nothing is lost or duplicated, bad data is quarantined, and alerts reach a live dashboard.

> All store data in this repository is **simulated**. No real retailer or customer data is used.

## The problem

A store's systems were not built to feed a cloud service. The till writes a CSV export on its own schedule, sometimes cut off mid-row or with a column renamed by an update. The scheduling system's API is rate-limited and hangs. The coolers log temperatures to files. The store's link drops, and its IT will not open an inbound port. Yet a warm cooler has to reach someone quickly, and a sales total must never count a basket twice.

StoreBridge is the piece in between: an agent in the store that only connects out and keeps every event until the cloud has it, and a cloud service that stores each event once and raises alerts. Each claim below is checked by breaking things on purpose.

```mermaid
flowchart LR
  subgraph store["In the store (simulated)"]
    till["Till CSV exports"] --> agent
    cooler["Cooler sensor logs"] --> agent
    sched["Scheduling REST API"] --> agent
    agent["Edge agent (.NET 10)<br/>map, set bad rows aside,<br/>SQLite outbox"]
  end
  agent -- "outbound only" --> kafka[("Kafka<br/>Event Hubs in Azure")]
  kafka --> consumer["Cloud service<br/>store each event once,<br/>run the alert rules"]
  consumer --> pg[("PostgreSQL<br/>row-level security per store")]
  pg -- "notices" --> serve["Dashboard server"]
  serve -- "SignalR" --> page["Dashboard page<br/>React + TypeScript"]
  agent -. "trace" .-> ai[["Application Insights"]]
  consumer -. "trace" .-> ai
```

## What runs

- **Edge agent** (.NET 10, in the store): reads the till's CSV exports and the cooler sensors' logs from drop folders and the scheduling system's REST API, sets bad rows aside with a reason, and keeps every event in a local outbox until Kafka has it.
- **Kafka**: carries the events to the cloud. In Azure, Event Hubs' Kafka endpoint does, with the same client code (ADR 019).
- **Cloud service** (ASP.NET Core): stores each event once in PostgreSQL, with row-level security per store, and runs the alert rules: a cooler warm for too long, a till export that never came, a file not read, rows set aside.
- **Dashboard** (React + TypeScript): one store's alerts, coolers, sales per half hour and data health, updated live over SignalR; a new alert pops up in a corner, and the tab's title counts the new ones.
- **Tracing** (OpenTelemetry): each file the store reads starts a trace that follows its events through Kafka to the cloud and to any alert they raise; in Azure, Application Insights shows it (ADR 020).

The decisions behind each part are in [docs/decisions](docs/decisions); what was built when, and what was measured, is in [PROGRESS.md](PROGRESS.md).

Not built yet: the "break it" panel, interactive API docs, an evals page, the Azure deployment beyond Event Hubs and Application Insights, sign-in with roles, and the Store Ops Agent ([docs/demo-plan.md](docs/demo-plan.md)).

The simulator's shapes are fitted from public data ([ADR 003](docs/decisions/003-real-data-for-shape-synthetic-incidents-for-labels.md)): lines per basket, units per line and the hour of each basket from dunnhumby's "The Complete Journey" receipts (only fitted counts are committed, as its terms require), and the rates of messy rows from the UCI Online Retail II dataset (CC BY 4.0). The incidents are injected and labelled, so the alerts can be scored.

## Results, as measured

From the full set of checks on 2026-12-05, on a laptop (each command is under "How it is checked"; dated detail in [PROGRESS.md](PROGRESS.md)):

- **Alerts on held-out days** (seeds 26–45, never used for tuning): 20 of 20 warm coolers found (recall 1.0, 95% interval 0.84–1.0; 47.5 minutes to detect at the median) and 26 of 26 missing till exports, with no false alarms.
- **The real run**: 47 of 47 checks. 12,283 messages carried 12,261 events: 22 were sent a second time because a frozen Kafka never acknowledged them (11 when the agent was killed, 11 when it was stopped), and each was stored once.
- **Through Azure Event Hubs**: 42 of 42 checks on the second attempt, and a till file's trace in Application Insights from its read to its alert. The first attempt ran out of time while catching up after a restart.
- **The containers**: 30 of 30 checks. **The demo in Chrome**: 11 of 11. **Tests**: .NET 386, the page 95, the simulator 99.

## Run the demo

Needs Docker and Python 3.14. The six containers' memory peaks add up to 840–890 MiB (two runs of `tools/docker_check.py`, on a Mac giving Docker about 4 GB). The simulated day is replayed at 120× from 07:00, so it takes about 9 minutes.

1. Make the simulated store-day (standard library only): `python3 -m sim.run --seed 1 --date 2026-11-23 --stores 1`
2. `cp .env.example .env`, then fill in its five secrets as it describes.
3. `docker compose -f compose.yaml -f compose.demo.yaml down -v` (a fresh day), then `docker compose -f compose.yaml -f compose.demo.yaml up --build`
4. Open http://127.0.0.1:8080 and sign in as `STORE-001` with `DASHBOARD_STORE_KEY` from `.env`.

What you see: about 3 minutes in, cooler COOLER-01 warms past 5 °C and its alert pops up without a refresh; about 6 minutes in, the 19:00 till export never arrives, the missing-export alert appears, and the sales chart shows that half hour empty. The data-health panel says what each feed delivered, what was set aside and why, and when the store's agent last reported.

`docker compose up --build` without the demo file runs the same services on the whole day at once.

## How it is checked

Every push runs these in GitHub Actions, and each can be run locally (see [CLAUDE.md](CLAUDE.md), "Commands"):

- **Tests**: .NET (xUnit, against a real PostgreSQL), the page (Vitest, with `npm audit`), the simulator (pytest). Locally, `tools/mutate.py` plants bugs that a test must catch.
- **The real run** (`tools/run_agent.py`): the real agent and cloud service on the simulated day, through hard kills, a hung API, Kafka stopped and paused, a till file left cut off mid-row and a column renamed by a till update. Nothing may be lost or stored twice, and every event and alert must be in its file's trace. Run by hand with `--event-hubs`, the same runs (all but the one that stops Kafka) go through Azure Event Hubs, and a till file's trace must show in Application Insights from its read to its alert.
- **The containers** (`tools/docker_check.py`): the Compose stack from empty volumes, its lockdown, and the dashboard's answers, including sales matching the till files to the penny.
- **The demo in Chrome** (`tools/demo_check.py`): the replayed day in a real browser under a strict Content Security Policy, with Kafka stopped at the end.
- **Alert evaluation** (`sim/eval_alerts.py`): precision and recall against the simulator's labelled incidents on held-out seeds; the build fails below the targets.
