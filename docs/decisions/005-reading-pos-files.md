# 005 — Reading POS files: built-in parser, quarantine rules from real data, content-based keys

- **Date:** 2026-11-23
- **Status:** accepted; a quoted field now ends at its line (012): one row per line, read with the same parser

## Context

The edge agent's first connector reads the till's CSV exports. Three things must hold: no row is
lost, no sale is counted twice, and store IT can see exactly what was wrong with a bad row. The
files are untrusted input.

## Decision

1. Parse with .NET's built-in `TextFieldParser`, reading strict UTF-8.
2. Map columns through configuration (`PosColumnMap`). A mapped column missing from the header
   rejects the whole file. A bad row is quarantined with its reason; the rest of the file goes
   through.
3. Decide what is "bad" from the real UCI export. Accepted: returns, cancellations, blank
   customer IDs, blank descriptions, fee codes such as `POST`, zero prices. Quarantined: zero
   quantity, negative price, unreadable numbers or times, times inside the daylight-saving gap,
   and rows with the wrong number of fields.
4. Idempotency key = SHA-256 of the sale's content (store, invoice, code, quantity, price, UTC
   time), each value length-prefixed, plus a counter for identical rows in the same file. Never
   the file name or row number.

## Alternatives considered

- **CsvHelper 34**, the usual .NET CSV library: rewritten from scratch in 34.0 (2026-10-28; 34.1
  on 2026-11-19). A weeks-old rewrite is the wrong base for code that must not lose rows, and
  every package on a store PC is one more thing store IT has to trust.
- **CsvHelper 33.1** (June 2025): mature, but already superseded.
- **Our own CSV parser**: quoted fields with commas and line breaks are where hand-written
  parsers go wrong.
- **Key from file name and row number**: a resent or overlapping export becomes a second sale.
- **Key from content alone, no counter**: two identical scans on one receipt collapse into one.
  1.137% of real UCI rows are exact duplicates, and we cannot tell which are real.
- **Reject the whole file for one bad row**: one typo would hold back half an hour of sales.

## Why (the short version)

A bad row is set aside with a reason and the rest keeps flowing, so nothing is silently lost.
The rules for "bad" came from a million real rows, which is why returns and blank customer IDs
pass: they are real sales. Each line's key is computed from what the sale is, so reading or
sending it twice is harmless downstream. I used the parser built into .NET because the popular
library had just been rewritten.

## Real-life example

Payment APIs such as Stripe take an idempotency key with each charge, so a retried request after
a timeout does not charge the card twice. Airport baggage screening is the quarantine half: a
suspicious bag is pulled aside with a tag saying why, and the belt keeps moving.

## Consequences

**Measured:** on the real UCI export (1,067,371 rows) the parser accepted 1,067,366 and
quarantined 5, all negative prices (bad-debt adjustments). The test takes 8.0 s, as reported by
the xUnit runner.

**Easier:** resent files and crash-retries produce the same keys, so the cloud can drop repeats.
Every quarantined row carries the row as read and a reason store IT can act on.

**Harder:** an hour repeated when clocks go back is read as standard time. Customer IDs such as
`13085.0` (Excel turned them into decimals) are kept as written; normalising them is a mapping
decision for later. If a till ever split one receipt across two files, identical lines across
the split could share a key.

**At 500 stores:** parsing runs at each store's edge, so it scales with the number of stores.
Revisit if a till exports something other than CSV.
