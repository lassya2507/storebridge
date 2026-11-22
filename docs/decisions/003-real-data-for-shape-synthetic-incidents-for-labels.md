# 003 — Real public data for shape and timing, synthetic incidents for the answer key

- **Date:** 2026-11-22
- **Status:** accepted

## Context

The simulator has to produce two things that pull in opposite directions.

**Realistic data.** If the checkout exports and sensor readings are obviously fake, nothing
measured downstream means anything: throughput claims are invented, and the connector never meets
the kind of malformed row a real store produces.

**A ground truth.** The alert evals compare what our rules fired against what actually went wrong,
to compute precision, recall and time to detect. That needs a labelled answer key — a list of the
problems that were really there. No public dataset has one. Nobody publishes "and at 14:32 the
cooler failed."

A third constraint: this repository is public, so whatever we commit has to be something we are
licensed to publish.

## Decision

**Split the problem.** Real public data supplies *parameters* — distributions describing shape and
timing. The simulator *generates* the data from those parameters and *injects* the incidents, which
are therefore labelled by construction.

Two sources, both **CC BY 4.0**, each used only for what it is actually valid for:

| Source | Used for | Not used for |
| --- | --- | --- |
| **UCI Online Retail II** (DOI 10.24432/C5CG6D) | POS export column shape; unit-price distribution; within-day timing dispersion at minute resolution; and the **real defect catalogue** driving the quarantine tests | Hour-of-day curve or basket size — measured and rejected, see below |
| **City of Melbourne Pedestrian Counting System** | The 24-bin within-day arrival curve, weekday and weekend | Absolute customer volumes — it is street footfall, not a door count |

**Cooler temperature readings are modelled, not sourced**, and labelled as such: no public
store-refrigeration dataset exists. The alert threshold is taken from the **FDA Food Code** (cold
holding of time/temperature-control-for-safety food at **41 °F / 5 °C or below**), so the one number
in the rule has a citable public basis rather than being chosen by us.

**Only fitted aggregates go into git** — `sim/profiles/*.profile.json`, a few kilobytes each, with a
provenance block naming source, URL, licence and attribution. Raw data lives in the git-ignored
`data/raw/` (currently about 200 MB). Everything generated is labelled **simulated**.

## Alternatives considered

- **Merge and deduplicate all the candidate datasets into one richer dataset.** The natural
  instinct, and the right one for a modelling problem. Rejected because **there is no join key** —
  not a missing one, a nonexistent one. Online Retail II is UK online gift wholesale at
  invoice-line level; Instacart was US grocery delivery at order level with hour-only timestamps
  and no prices; dunnhumby is a US household panel whose dates are day *numbers*. No shared
  customer, product, store or time index. A merged row would describe nothing real, and
  deduplication needs an identity to deduplicate against. More rows is not more information when
  the rows describe different universes. We also do not need rows: we need a generator, and a
  generator needs distributions.
- **Fully synthetic with chosen numbers.** Rejected as the default, though kept as the fallback. It
  would work, but every figure in the demo would then be one we invented, and the quarantine tests
  would only ever meet defects we had imagined.
- **Instacart Online Grocery Shopping 2017** — our first choice for the arrival curve. **Withdrawn:**
  its dataset page returns 404 and its S3 object 403. Its terms require citing that page, which we
  cannot honestly do, and a third-party re-upload would mean relying on someone else's licence
  claim for data the owner has removed. Dropped.
- **dunnhumby "The Complete Journey"** — genuine in-store grocery transactions with store id and
  transaction time, so the only remaining source of real retail **basket sizes**. Not rejected,
  **pending**: it needs a registration form. Our earlier objections were wrong on two counts —
  "not redistributable" does not bite when we only commit fitted aggregates, and day-numbers do not
  matter for a distribution. Until it arrives, basket size is an explicitly flagged modelling
  assumption.
- **Deriving incident labels from anomalies in real data.** Tempting, and wrong. We would be
  grading our rules against labels we had guessed, which is the simulator marking its own homework
  in a new costume. Incidents stay injected.

## Measurements that changed the plan

Both of these replaced an assumption with a number, and both were found by measuring rather than
reasoning.

1. **Online Retail II's hour-of-day curve is unusable for a store.** Measured: a single peak at
   12:00, nothing before 07:00, nothing after 20:00 — an office buying from a wholesaler. This was
   predicted and is now confirmed, which is why a second source exists at all.
2. **Its basket size is also unusable.** Measured: mean 26.0 lines per invoice, median 16, p99 202,
   max 1350. Wholesale bulk, not a shopper's trolley. This was *not* predicted; the original plan
   claimed this dataset would supply basket size, and the measurement refuted it.
3. **Sensor choice dominates the arrival curve.** Bourke Street Mall and Melbourne Central give a
   broad 11:00–19:00 shopping plateau peaking at 13:00. Flinders Street Station's barriers give a
   commuter double-spike at 08:00 (10.0%) and 17:00 (12.3%) with a midday dip. Averaging all 97
   sensors would have silently blended the two. The station curve is kept in the profile, clearly
   marked unused, so the choice is visible rather than asserted.

## Why

I needed data realistic enough that the measurements mean something, and labelled well enough to
score alerts against. No public dataset gives both, so I split it: real data supplies the
distributions, the simulator generates from them and injects the faults, so every incident is
labelled by construction. I deliberately did not merge the candidate datasets, because they share
no join key — a merged row would describe nothing real, and what I needed was a generator, not more
rows. Two things I only learned by measuring: the retail dataset's hourly curve is an office-hours
B2B shape, and its baskets average 26 lines, so it is wholesale — both unusable for a store, and
the second one refuted my own plan. The best thing the real data gave me wasn't statistics, it was
defects I wouldn't have invented: 2.2% of rows have negative quantities because returns are
legitimate, so an obvious "quantity must be positive" rule would have quarantined 2% of real sales.
You cannot tell bad data from unusual-but-valid data without domain knowledge.

## Real-life example

This is how flight simulators and crash-test programmes work, and for the same reason. The
aerodynamics are measured from real aircraft; the engine fire happens on a schedule the instructor
controls, because the point is to grade the response against a known event. You cannot certify a
pilot by waiting for a real emergency, and you cannot measure an alerting system's recall against
incidents you are not sure happened.

## Consequences

**Easier:** precision, recall and time-to-detect are computable because the labels are exact. The
quarantine tests at item 3 get a catalogue of real defect types instead of our imagination. Every
number we quote traces to a measurement or to a cited public threshold. The repository stays small
and licence-clean, because only kilobyte-scale profiles are committed.

**Harder:** two fitting scripts and their raw inputs must stay reproducible, so provenance blocks
and checksums matter. The arrival curve rests on a proxy (street footfall) and a judgement call
(sensor selection), both of which have to be stated every time the curve is used. Basket size is an
open assumption until dunnhumby arrives.

**What we would revisit:** replacing the footfall proxy with real door-count or transaction-time
data if a cleanly-licensed source appears; and, once the alert rules are tuned, confirming that the
evals are run on **held-out simulator seeds and at least one incident variant never used for
tuning**, which is the real defence against grading our own homework.
