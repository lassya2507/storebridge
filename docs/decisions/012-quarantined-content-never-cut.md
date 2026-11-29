# 012 — Quarantined content is never cut: one row per line, big content in parts

- **Date:** 2026-11-28
- **Status:** accepted; replaces part of 005 (a quoted field no longer spans lines), 009 (a grown file's
  last stored row is not stored again) and 010 (a bad item's content is no longer cut at 2,000 characters)

## Context

Kafka takes at most 1,000,000 bytes in one message (librdkafka's limit; Event Hubs Standard takes
1 MB). A quarantined row is kept whole so store IT can see what the till wrote, and nothing bounded
it: a cut-off export's last line can be as long as the 16 MiB file limit. A probe of the real parser
(1,000 rows, one quote opened and never closed in row 10) found worse: rows 10–1,000, 991 real sales,
became one quarantined "row" of 68,379 characters, because a quoted field could run on over lines.

## Decision

1. **One row per line.** The parser reads one line at a time, so a quoted field ends at its line,
   and a quote that never closes costs its own row only. No field of the real UCI export (1,067,371
   rows) has a line break in it; 15,490 have a comma, which a CSV writer quotes, and a write cut
   inside one of those is the case that swallowed the rest of the file.
2. **A line over 10,000 characters is quarantined unread**: 82 times the longest line of the real
   export (122 bytes). So every record stays far below the size of one message.
3. **Nothing is cut; big content goes in parts.** Quarantined content over 100,000 characters is
   stored as numbered parts, in the same transaction as the read. Each part carries part *i* of *n*,
   the row's key and the SHA-256 of the whole content, so the cloud can join them and check that
   none is missing. JSON writes a character as at most 6 bytes, so a part stays under 600 KB.
4. A stored row can no longer change, so a grown file stores only the rows after those already
   stored (009 stored the last one again in case a quoted field was still open).

## Alternatives considered

- **Cut the content at 2,000 characters** (what the scheduling feed did): the cloud loses what comes
  after. In the probe that was 991 sales.
- **Keep it whole and let the dead letter take it**: the cloud would hear that a row was too big,
  not what it said.
- **Claim check** (big content in blob storage, a ticket in the message): one more service,
  credential and slice of memory, for something rare.
- **Compression alone**: Event Hubs takes only gzip, and it makes content smaller without bounding it.
- **Recover only at the end of the file** (start again after a quote that never closes): a stray
  quote that "closes" on a later row's quote still swallows every row in between.

## Why (the short version)

One bad quote should cost one row, not the rest of the file. And nothing the agent sets aside is
ever cut: what does not fit in one message travels as numbered parts with a checksum.

## Real-life example

A sofa delivered in three boxes labelled "1 of 3": it is unpacked once all three have arrived, and
the packing list proves nothing is missing.

## Consequences

**Measured** (2026-11-28):

- Before, the probe (`dotnet fsi` on the built agent) stored 9 of the 1,000 rows. Now the bad row is
  the only one lost (`A_quote_that_never_closes_costs_its_own_row_not_the_rows_after_it`).
- The real UCI export through the parser (`Real_uci_export_every_row_is_accounted_for`, local only):
  1,067,371 rows, 5 quarantined (the negative prices), as before.
- A parser per line: 1,228 ms warm and 2,784 ms cold for 200,000 lines (17.9 MiB), against 572 ms for
  one parser over the whole file; 4–8 ms for a 600-line export.
- `tools/run_agent.py`: a till file with an unclosed quote in row 3 of 6 gave 5 sales and 1
  quarantined row in Kafka, and a line of 3,000,060 characters reached Kafka whole, in 31 parts,
  its SHA-256 checked.
- A cooler log growing for 60 passes stores 60 readings (it stored 119 under 009).

**Harder:** a till that really puts line breaks inside quoted fields would have those rows
quarantined, not stored; that would need a setting per feed [fill in: a real till that does]. The
cloud must join the parts (item 5).
