# 003 — Real public data for shape and timing, synthetic incidents for the answer key

- **Date:** 2026-11-22
- **Status:** accepted
- **Revised:** 2026-11-23 — dunnhumby replaced the Melbourne footfall curve and supplies basket
  composition.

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

Two sources, each used only for what it is actually valid for:

| Source | Used for | Not used for |
| --- | --- | --- |
| **UCI Online Retail II** (DOI 10.24432/C5CG6D) | POS export column shape; unit-price distribution; within-day timing dispersion at minute resolution; and the **real defect catalogue** driving the quarantine tests | Hour-of-day curve or basket size — measured and rejected, see below |
| **dunnhumby "The Complete Journey"** (receipt-level grocery transactions) | Lines per basket, units per line, and checkout hour, weekday and weekend | Per-store volume — 2,500 frequent-shopper households spread over 582 stores |

**Cooler temperature readings are modelled, not sourced**, and labelled as such: no public
store-refrigeration dataset exists. The alert threshold is taken from the **FDA Food Code** (cold
holding of time/temperature-control-for-safety food at **41 °F / 5 °C or below**), so the one number
in the rule has a citable public basis rather than being chosen by us.

**dunnhumby's wording, checked.** Its page calls the data "a representation of household level
transactions". Its user guide describes "a national grocery retailer for which we have detailed
transaction data", each row "essentially the same line that would be found on a store receipt",
and never calls it dummy data, as it does for "Let's Get Sort-of-Real". So: real receipts,
anonymised. Its terms allow research, personal or non-commercial use and do not allow the data to
be redistributed, so only counts are committed. The data has day numbers, not dates; the weekend
is inferred from two adjacent days that carry about a fifth more baskets and shift toward midday.

**Only fitted aggregates go into git** — `sim/profiles/*.profile.json`, a few kilobytes each, with a
provenance block naming source, URL, licence and attribution. Raw data lives in the git-ignored
`data/raw/` (currently about 1 GB). Everything generated is labelled **simulated**.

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
  its dataset page returns 404 and its S3 object 403 (re-checked 2026-11-22). Its terms require
  citing that page, which we cannot honestly do, and a third-party re-upload would mean relying on
  someone else's licence claim for data the owner has removed. Dropped.
- **Instacart re-hosted on Kaggle**, reconsidered 2026-11-22 because Kaggle is a trusted platform.
  Rejected on two separate grounds, both worth keeping:
  1. **The licence is not the publisher's.** The Kaggle dataset page is labelled "CC0: Public
     Domain", but that field is filled in by whoever uploaded it, and the uploader is not Instacart.
     Provenance is about who published the data, not where it was downloaded from.
  2. **A widely-read notebook on it computes basket size wrongly.** It derives
     `products_per_order` with a `groupby(...).max()` and then histograms
     `order_products_train['add_to_cart_order']` instead — the *position* of each item in its
     basket, across all 1.38 M rows, which decreases by construction. Its summary contradicts
     itself as a result ("between 5 and 7" in one bullet, "1 to 6" in another). The same notebook
     states that day-of-week identity is assumed rather than known.
- **dunnhumby "Let's Get Sort-of-Real"** — 47 M baskets across ~760 stores, which is exactly our
  multi-store shape. Rejected: dunnhumby's own page calls it "dummy data … we've replicated the
  typical patterns found in real in-store data". Fitting our generator from it would be synthetic
  measured from synthetic, defeating the purpose of this ADR.
- **City of Melbourne pedestrian counts** (CC BY 4.0) — the arrival curve until 2026-11-23.
  Replaced: it counts people walking past city-centre shops, which peaks at 13:00, while grocery
  receipts peak at 17:00. A direct measurement beats a proxy. Its script and profile are in git
  history (commit e9f674d).
- **Open Food Facts, for real grocery product names.** Openly licensed and a good fit on the face
  of it, but **ODbL**, which adds share-alike: extracting a product list into `sim/profiles/`
  would arguably create a derivative database and oblige us to license it under ODbL too. That is
  a second licence inside the repo in exchange for cosmetics, since product names affect no
  measurement. The catalogue in `sim/run.py` is hand-written instead.
- **Deriving incident labels from anomalies in real data.** Tempting, and wrong. We would be
  grading our rules against labels we had guessed, which is the simulator marking its own homework
  in a new costume. Incidents stay injected.

## Measurements that changed the plan

Each of these replaced an assumption with a number, and each was found by measuring rather than
reasoning.

1. **Online Retail II's hour-of-day curve is unusable for a store.** Measured: a single peak at
   12:00, nothing before 07:00, nothing after 20:00 — an office buying from a wholesaler. This was
   predicted and is now confirmed, which is why a second source exists at all.
2. **Its basket size is also unusable.** Measured: mean 26.0 lines per invoice, median 16, p99 202,
   max 1350. Wholesale bulk, not a shopper's trolley. This was *not* predicted; the original plan
   claimed this dataset would supply basket size, and the measurement refuted it.
3. **Real grocery baskets are mostly small.** The assumed basket was a weekly shop: median 9
   lines, 0.5% single-line. dunnhumby's 251,552 grocery baskets have a median of 5 lines and 14.7%
   single-line. The generator had also assumed 1–3 units per line, evenly; real lines are a single
   unit 80.2% of the time.
4. **The footfall proxy peaked at the wrong hour.** Melbourne street footfall peaks at 13:00;
   grocery checkouts peak at 17:00, weekdays and weekends alike. Weekends spread out more: 30.6% of
   weekend baskets fall in 11:00–14:59, against 24.3% on weekdays.

## Why (the short version)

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

## Where the real data is used directly

Fitting parameters is not the only use, and treating it as the only one undersold what these
datasets are for. Two further uses, decided 2026-11-22:

- **The raw UCI export is the connector's adversary.** Item 3 points the file-drop connector at the
  actual 1,067,371-row file, with its measured 22.767% missing customer IDs, 1.137% exact duplicate
  rows, `C`-prefixed cancellations and non-numeric stock codes such as `BANK CHARGES`. Surviving
  mess that nobody designed for us is a stronger claim than surviving mess we injected. The file
  stays git-ignored and the test skips when it is absent, so CI never depends on it.
- **Real rows are never emitted as our output.** Everything the generator writes is synthetic,
  reproducible from a seed and labelled simulated. That is what keeps the licensing and privacy
  story simple, and it is why the raw data is an input to measurement and a test fixture, never a
  source of rows we ship.

## Consequences

**Easier:** precision, recall and time-to-detect are computable because the labels are exact. The
quarantine tests at item 3 get a catalogue of real defect types instead of our imagination. Every
number we quote traces to a measurement or to a cited public threshold. The repository stays small
and licence-clean, because only kilobyte-scale profiles are committed.

**Harder:** two fitting scripts and their raw inputs must stay reproducible, so provenance blocks
and checksums matter. Basket composition and checkout hours come from one US retailer's frequent
shoppers, with the weekend inferred rather than given; the profile states both. dunnhumby's terms
are non-commercial, so a commercial use of this simulator would need other data or permission.

**What we would revisit:** an openly licensed source of grocery receipts, which would lift the
non-commercial limit; and, once the alert rules are tuned, confirming that the evals are run on **held-out simulator seeds and at least one incident variant never used for
tuning**, which is the real defence against grading our own homework.
