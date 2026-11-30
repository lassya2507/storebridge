# 017 — Replay the simulated day over time, readings one tick behind the till

- **Date:** 2026-11-30
- **Status:** accepted 2026-11-30 (agreed before code: the replayer, then run 5 to measure it)

## Context

The simulator writes a whole store-day at once, so the agent reads it in about a minute and every
alert fires together. The dashboard (ADR 016) has to show alerts appearing as the day happens.
Compressing a day into minutes breaks two things the real world guarantees:

- The agent reads a file only once it has been unchanged for its settle time (20 s by default),
  checked once per agent tick (30 s by default). A log appended faster than that is never read
  until it stops.
- The missing-export rule (ADR 014) judges "missing" by the store's clock, the latest event time,
  cooler readings included, with 15 minutes' grace. At 120x the grace lasts 7.5 seconds, less than
  the agent's own delay, so a reading could reach the cloud before the export it follows and raise
  an alert the day never had. Alerts are never deleted.

## Decision

`sim/replay.py` copies the simulator's finished day into a separate live folder over time: each
till export whole at its slot (written under a hidden name, then renamed), each cooler log grown by
whole lines (ADR 009 stores only the new rows). At the end the live folder is byte for byte the
simulator's. Two rules:

1. Its tick must be longer than the agent's settle time plus two agent ticks.
2. Readings run one tick behind the till: a reading later than an export's slot is written at least
   one tick after that export, including in the first burst when the replay starts mid-day.

Defaults for the demo: 120x, a 10 s tick, from 07:00 (a day in 8 min 40 s). `run_agent.py` run 5
replays the day at 1,200x with a 6 s tick through the real agent, Kafka and cloud service.

## Alternatives considered

- **The simulator writes in real time:** one script would both make and deliver the data, and the
  alert evaluation needs the whole day at once.
- **A new cooler file per time slice:** not what a sensor gateway writes, and it would skip the
  grown-file path real stores use.
- **A lower settle time so a fast tick works:** shapes the agent to fit the replay; the replay fits
  the agent.
- **A fake clock in the agent:** not needed: the cloud's rules run on event time, the store's clock.
- **No lag, relying on the agent reading the till folder before the cooler folder in each pass:**
  true today, but a write that lands between the two scans, a reordered connector list or a slow
  read would raise a permanent false alert. The lag costs one tick of delay on readings.

## Why (the short version)

The replay changes when data arrives, never what arrives, and keeps the order a real store's data
arrives in: the till's file always before any reading that could call it missing.

## Real-life example

Payment companies replay a recorded day of card transactions into a test system at many times
normal speed to check that fraud alerts fire; the order the transactions really arrived in must be
kept, or the replay raises alerts real life never would.

## Consequences

**Measured (2026-11-30):**

- `pytest sim/tests/test_replay.py`: 25 tests on a fake clock, at the demo pace and run 5's, from
  07:00 and from noon. `python3 -I tools/mutate.py "$PWD" replay` (13:05:44–13:06:03 EST): 11 bugs,
  11 caught, among them readings not held back (P1), the first burst not held back (P2) and an
  export written in place (P5).
- `python3 -I tools/run_agent.py "$PWD"` (13:07:21–13:11:58 EST): 37/37. Run 5: 07:00 to midnight
  at 1,200x in 60.1 s; 9,214 sales and 2,898 readings, each stored once; the cooler logs read 10
  times each as they grew; exactly the alerts of the day read at once, the warm cooler (store 12:49)
  in PostgreSQL 27.5 s in, the missing export (store 19:15) 45.6 s in. The whole real run took
  4 min 37 s, 1 min 16 s more than before run 5.
- **Negative result:** with the lag removed (P1), the whole real run still passed
  (`python3 -I tools/mutate.py "$PWD" real-run-replay`, 13:12:32–13:16:56 EST): the agent reads the
  till's folder before the cooler folder in each pass, so a false alert needs a write to land in the
  milliseconds between the two scans. Run 5 does not guard the lag; the unit test does, every time.
  Run 5 guards what only the real pipeline shows: a day delivered over time is read as it grows,
  stored once, and alerted on while it runs. The lag stays: it costs one tick of delay on readings,
  and a false alert, once raised, is permanent.

**Known limits:** the scheduling API serves its whole schedule from the start (a schedule is
published ahead); the replay covers files only. The replay must start into an empty folder, so an
interrupted one is started again from the beginning.
