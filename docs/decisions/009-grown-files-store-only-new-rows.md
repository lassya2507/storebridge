# 009 — A file that grows: store only its new rows

- **Date:** 2026-11-27
- **Status:** accepted; row *R* is no longer stored again (012): a row is one line, so appending cannot change it

## Context

A cooler log gains a row a minute all day. Each change made the connector read and store the whole
file again, so a day of passes stored 1 + 2 + … + n rows. The keys made the repeats harmless
downstream, but every repeat is disk written now and, after item 4, a message sent.

## Decision

The ledger records how far each read got: the first *L* bytes, the *R* complete rows in them, and a
fingerprint (SHA-256) of those bytes. When the file grows and still starts with exactly those bytes,
it is the same file, grown, and only rows from *R* onwards are stored. Row *R* is stored again on
purpose: bytes appended after it can still change it (a quoted field that had not closed). Its key
makes the repeat harmless. A file that does not start with those bytes was rewritten, and is
stored in full.

The whole file is still read and parsed each time. Files are at most 16 MiB, and parsing from the
top keeps the POS repeat counter and the sensor conflict check correct.

## Alternatives considered

- **Read only the new bytes, from a saved offset** (how log shippers tail files): less reading, but
  the parser's state (column map, POS repeat counter, readings seen) would have to be saved and
  restored, and trusting the offset without checking the earlier bytes would miss a rewritten file.
- **Skip every row already read, the last one included**: one fewer repeat per pass, but a row
  split across a pause would stay quarantined as "malformed quoting" and never be stored.

## Why (the short version)

The cost that grew with the day was storing and sending, not reading. Fingerprinting the part already
stored tells "grown" from "rewritten" without trusting file sizes or names.

## Real-life example

A bank statement download: the app fetches the whole statement, but only adds transactions after
the last one it already has, and re-checks that last one in case it was still pending.

## Consequences

**Measured** (2026-11-27, `A_sensor_log_that_grows_all_day_stores_each_reading_at_most_twice`, a
cooler log growing one reading per pass for 60 passes): **119** readings stored (60 distinct). With
the change undone for one run (mutation G1 in `tools/mutate.py`), the same test stored **1,830**.
`python3 -I tools/mutate.py "$PWD" connector ledger`: 27 injected bugs, 27 caught.

**Harder:** the ledger line format changed (`CutOff` became `Stored`). An older ledger still loads;
its files are read once more in full, and the keys absorb the repeat.
