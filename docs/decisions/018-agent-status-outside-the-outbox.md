# 018 — The agent reports what waits at the store, outside its outbox

- **Date:** 2026-11-30
- **Status:** accepted 2026-11-30 (agreed before code)

## Context

The dashboard's data-health panel (ADR 016) must say how many events wait at the store. That count
lives only in the agent's outbox (ADR 011), and when the link to the cloud is down, which is when
the count matters, nothing from the agent reaches the cloud.

## Decision

Every `StatusEverySeconds` (60 by default, 5 in the demo, 0 for none), the agent sends an
`AgentStatus` message straight to Kafka, never through its outbox: events waiting, dead letters,
when the oldest waiting event was stored, how often it reports, and the time zone it reads the
till's times in (`EdgeAgent:StoreTimeZone`). It sends one only while Kafka
answers (the last batch was acknowledged), and waits at most 5 s for it. The cloud stores it as an
event of its own type, apart from the store's feeds. The panel shows the latest; once the agent is
three of its intervals late it says "Not heard from the store's agent since …", and it reads the
panel every 30 s, since a quiet agent rings nothing. The cloud checks the agent's time zone against
its own `StoreTimeZone` (ADR 016, decision 10; zones with the same rules count as the same), and the
panel says when they differ: the sales panel's day and half hours would be wrong. The zone's name
comes from the store: cut to 100 characters, and a name that is a path is refused by .NET's lookup
(tested).

The status has **no event time**. The rules read the store's clock from event times (ADR 014), and
a status stamped with the agent's own date would move that clock.

## Alternatives considered

- **Through the outbox:** during an outage statuses queue behind the backlog and arrive once it has
  drained, reporting a backlog that is gone.
- **Inferred in the cloud from delays** (agent stored to cloud stored): says something is late, never
  how much waits.
- **A topic and table of their own:** more to run and secure for a few bytes a minute.

## Why (the short version)

During an outage the truth is silence, so the agent sends nothing and the dashboard says when it
last heard. When the link returns, the next status says what is waiting now.

## Real-life example

A delivery driver's app pings its location every minute. When the phone loses signal the dispatcher
sees "last seen 2 min ago", not a queue of old pings arriving later.

## Consequences

**Measured (2026-11-30):** see PROGRESS.md (item 6c2) for the tests, the planted bugs and the runs.
Breaking it on purpose, an event time on the status did worse than predicted: it moved the store's
clock a week ahead, so the rule judged the real day too old and the day's missing export was never
raised (`AlertRulesTests`, the status test, failed as it must).

**Known limits:** a mismatched time zone is shown on the data-health panel, not raised as an
alert; the agent's own setting is the one that reads the till, so the fix is the dashboard's
setting. At 60 s a store sends 1,440 statuses a day, stored as rows; at 500 stores that is
about 720,000 rows a day, and old statuses will need deleting (only the latest is read). In the real
run statuses are off in runs 1–4, whose pause checks count exactly what Kafka wrote, and on in run 5.
