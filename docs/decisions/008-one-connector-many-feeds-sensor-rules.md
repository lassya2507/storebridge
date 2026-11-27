# 008 — One file-drop connector for every CSV feed; rules for sensor readings

- **Date:** 2026-11-26
- **Status:** accepted

## Context

The second feed, cooler sensors, arrives the same way as POS exports: CSV files in a folder. Its
rows are different (one reading per row: time, store, asset, metric, value), and so is what
"bad" and "duplicate" mean. Item 5's cooler rule needs these readings.

## Decision

1. **One connector, many feeds.** `FileDropConnector<T>` (scanner, ledger, read once, store, then
   ledger) is shared; each feed supplies only a parser and a record type. The CSV handling common
   to all parsers (strict UTF-8, header, row width, quarantine keys) lives in `CsvFile`. The Worker
   polls every `IConnector`; one failing feed never stops the others. Store ID, time zone and
   state folder are agent settings; each feed has its own folder, ledger and files, and can be
   switched off.
2. **Sensor rules.** Quarantined: another store's ID, a blank asset or metric, a value that is not a
   number (`NaN` included), a time without a zone, and a second, different value for the same
   sensor, metric and moment. **Not quarantined: extreme values.** A cooler at 22 °C is the incident
   the alert rule exists for.
3. **Sensor keys** come from store, asset, metric, UTC time and value, with no repeat counter: a
   sensor gives one value per moment, so an identical row is the same reading.

## Alternatives considered

- **A second copy of the connector for sensors**: every fix (cut-off rows, ledger order) would have
  to be made twice, and the copies would drift.
- **A range check on values** (say, −40 to 60 °C): it would quarantine the readings that matter
  most, and the right range depends on the sensor. Range judgements belong in the alert rules.
- **A key without the value**: a later, different reading for the same moment would be dropped
  downstream as a duplicate, hiding a conflict. With the value in the key, a conflict across
  files stays visible; inside one file it is quarantined.
- **A key with a repeat counter, as for POS**: two identical POS rows can be two items; two
  identical sensor rows cannot be two readings.

## Why (the short version)

Everything that made POS files safe to read (wait until finished, read once, store before marking
done) is about files, not tills, so it is shared. What differs is the data: for a till, a strange
row is suspect; for a sensor, a strange value is the news. So the sensor parser rejects only what
cannot be a reading, and passes on every real reading, however alarming.

## Real-life example

A hospital's monitoring desk: a heart-rate feed reading 180 is not discarded as an error, it is the
alarm. What is discarded is a reading with no patient ID, or one from another ward's monitor.

## Consequences

**Measured** (2026-11-26): `dotnet test` 103 passed; `python3 -I tools/mutate.py "$PWD"` 64 injected
bugs, 64 caught; `python3 -I tools/run_agent.py "$PWD"` read 29 POS files (9,214 lines) and 2 cooler
files (2,880 readings), 0 quarantined; `python3 -I tools/docker_check.py "$PWD"` 15/15. The faulted
cooler's peak, 17.01 °C, came through as an ordinary reading.

**Easier:** a new CSV feed is a parser and a few lines of setup. A store without sensors sets
`EdgeAgent:CoolerDrop:Enabled=false`.

**Harder:** a sensor file that grows all day (one row a minute) is re-read whole on each change;
the keys make that harmless but wasteful. Reading only the new bytes of a grown file, or MQTT
(Should tier), fixes it. No public cooler telemetry was found, so these rules come from the data's
shape, not a real export.
