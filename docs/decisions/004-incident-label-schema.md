# 004 — Fix the incident label schema before writing any alert rule

- **Date:** 2026-11-23
- **Status:** accepted

## Context

The simulator injects faults; later, alert rules try to spot them. Scoring that needs an
answer key: a list of what actually went wrong and when. Two ways to get the order wrong:

- Write the rules first, then write labels that match what they happen to detect. The
  evaluation then measures nothing.
- Model the label times from the thermal constants rather than reading them off the data
  we emitted. The label and the file then drift apart whenever a constant changes.

A third problem is subtler. A cooler fault does not become visible the instant it starts.
A compressor that fails at 11:47 takes time to warm the air past the limit; in one
measured run the first breach landed at 12:04. Scoring detection from 11:47 charges a rule
17 minutes for evidence that did not exist.

## Decision

Define the schema first, in `sim/incidents.py`, with three separate timestamps:

| Field | Meaning |
| --- | --- |
| `started_at` | the physical fault begins; nothing in the data shows it yet |
| `detectable_at` | the first emitted record that could reveal it |
| `ended_at` | resolved, or `null` if still open at end of day |

**Time to detect is measured from `detectable_at`.** `detectable_at` is read back out of the
data we just wrote — the timestamp of the first cooler reading at or above the limit — not
computed from the model.

Labels go to `data/out/truth/`, the feeds to `data/out/feeds/`. The agent is pointed only
at `feeds/`.

The truth file also lists **benign excursions**: real refrigeration defrosts on a cycle and
goes briefly above the limit without the food being at risk. These breaches are in the data
and deliberately not labelled as incidents. Without them a rule that alerts on a single
warm reading would score perfect precision.

The cold-holding limit is 5 °C (41 °F) from the US FDA Food Code 3-501.16, cited in the
file, so the threshold is not a number we chose.

## Alternatives considered

- **Labels alongside the feeds.** Simpler paths, but one mistake in a connector's glob and
  the agent reads its own answer key. The directory split makes that impossible rather than
  unlikely, and a test asserts it.
- **One timestamp per incident.** Less code. But then either detection is scored against a
  moment the data could not show, or `started_at` is quietly redefined to mean "detectable",
  and the simulator stops being able to answer "how fast did we notice?" honestly.
- **No benign excursions** — a clean world where every breach is a fault. Rejected because
  precision becomes meaningless: the naive rule wins.
- **Deriving labels from anomalies in real data.** Covered in ADR 003: it means grading
  against labels we guessed.

## Why (the short version)

The answer key has to exist before the thing it grades, and it has to be computed from the
data rather than from the model, or the measurement is circular. Splitting "when it broke"
from "when it became visible" is what makes time-to-detect a fair number — no rule can beat
physics. And leaving real-but-benign threshold breaches in the data unlabelled is what makes
precision worth reporting.

## Real-life example

Smoke alarm testing. The fire starts when the chip ignites, but the alarm can only sound
once enough smoke reaches the sensor — you rate the alarm from the second moment, not the
first. And a certification lab deliberately includes burnt toast: an alarm that screams at
every cooking smell is not a good alarm, and you only discover that if the test includes
smoke that is not a fire.

## Consequences

Easier: the alert evaluation has nothing to invent, and the seed makes tuning and held-out
scoring possible from day one.

Harder: every new incident kind must define what "detectable" means for it, which is real
design work. The missing-export incident needed a grace period (15 minutes) before absence
counts as evidence, and that choice is now recorded in its `ground_truth` rather than buried
in a rule.

At 500 stores: the truth file grows linearly and will need partitioning by store and day.
The schema already carries `store_id`, so that is a storage change, not a schema change.
