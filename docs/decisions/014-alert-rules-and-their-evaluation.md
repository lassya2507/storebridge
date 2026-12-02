# 014 — Two alert rules in the cloud, tuned on some seeds, scored on others

- **Date:** 2026-11-29
- **Status:** accepted 2026-11-29; every number under "Frozen before tuning" was written before any
  rule ran, and N before any held-out seed was generated; rule A made defrost-aware, and seeds 6–25
  turned into tuning data, by ADR 015

## Context

The cloud stores each event once (ADR 013). Now it has to say when something is wrong: a cooler
holding food above the safe limit, or a till export that never came. The simulator's answer key
(ADR 004) labels both kinds, with `detectable_at` as the first moment the data could show it.

Three things make this easy to get wrong:

- **Defrosts are warm on purpose.** A walk-in cooler defrosts four times a day, ended by a 30-minute
  fail-safe timer, and "the interior temperature may rise 10°F to 20°F" ([Polar King, sequence of
  operation](https://polarking.com/polar-king-sequence-of-operation-walk-in-coolers-and-freezers/)).
  Heatcraft's controller defaults to 30 minutes for electric and 40 for air defrost ([Beacon II
  manual, H-IM-67H](https://assets.heatcraftrpd.com/literature/installation-and-operation-manual/other/current/H-IM-67H.pdf));
  its unit cooler manual's example is a 20-minute defrost ([H-IM-UC](https://assets.heatcraftrpd.com/literature/installation-and-operation-manual/unit-coolers/current/H-IM-UC-HFC.pdf)).
  The simulator's defrosts lasted 7 minutes and rose 3 °C: a rule tuned on them would alarm at
  every real defrost.
- **No rows is not no file.** An export with no sales (a quiet half hour, a cashier off sick) sends
  no sale events, so the cloud cannot tell it from an export that never came.
- **A rule judged on its own tuning data looks better than it is.**

The FDA Food Code lets cold food go without temperature control for at most 4 hours (3-501.19),
so an alert within an hour of the first warm reading leaves time to save the food.

## Decision

1. **Rules run in the cloud service, as SQL over `events`, after each stored batch.** Alerts go
   into an add-only `alerts` table keyed by store, rule, asset and the start of the evidence, so
   running a rule again changes nothing. The same SQL answers the evaluation. They also run for every
   store at startup, and a stop lets them finish for what is already stored, for at most 5 s
   (`EventConsumer.RulesOnStop`): a batch is marked done before its rules run, so a stop that cut
   them short left its alerts until the next start (found by the real run, 2026-12-01). Each run
   logs how long it took and each new alert its key, so every alert has a log line behind it and
   the 5 s has a measurement behind it. What happened after an alert (a cooler back below the
   limit, a missing export arriving, a refused file read once its column is mapped, a cut-off row
   completed) is read from the events whenever the alerts are read, never written into the alert
   (2026-12-02): a page that kept saying "none of its rows are in the cloud" after the fix was wrong.
2. **Event time.** A rule judges by the readings' own timestamps, and an alert carries the time of
   the reading that raised it. Time to detect = that time − `detectable_at`. The simulator writes a
   cooler's whole day in one file, so the wall clock would time the file, not the rule.
3. **Rule A, cooler too warm (critical):** every reading at or above 5 °C (the label's limit, FDA
   Food Code 3-501.16) for N minutes. A reading below the limit ends the run.
4. **Rule B, till export missing (warning):** the edge agent sends a `FileReceived` event for every
   file it records, with counts and never content, so an export with no rows still arrives. A slot
   is missing when the store's clock (its latest event time) passes the slot's time plus 15 minutes
   and no file of that slot's name was received. The schedule comes from configuration. Nothing is
   inferred from sales volume or from who was working.
5. **The simulator's defrosts come from the sources above, for every seed, before tuning.**
6. **Files that came but were not stored are alerted too** (added 2026-11-29). Rule B counts any
   received file as arrived, so without these a till update that renamed a column would lose every
   export without a word. **Rule C, file not read (warning):** the agent rejected the file whole (a
   mapped column missing), or it was too large, refused or empty; the alert carries the agent's
   reason (cut to 200 characters; it names the missing column), sent with the file's arrival event
   since 2026-12-01. **Rule D, rows quarantined
   (info):** a read that set rows aside (ADR 012), with that read's own count from its arrival
   event. No thresholds, so nothing to tune; tested, not scored.

## Frozen before tuning

- **N candidates:** 15, 30, 45, 60, 90 minutes. **Pick:** the highest F1 on the tuning seeds; a tie
  goes to the smaller N (faster alerts).
- **Export schedule (an assumption, as the simulator's):** every 30 minutes, 07:30 to 22:00 UTC,
  named `pos_<store>_<yyyymmdd>_<hhmm>.csv`; grace 15 minutes.
- **Defrosts (sourced):** four a day, 6 hours apart; each cooler's lasts 20–40 minutes and rises
  5.6–11.1 °C (10–20 °F) at its peak.
- **Tuning:** seeds 1–5. **Held out:** seeds 6–25, generated only after N is chosen.
- **Held out only, never seen in tuning** (assumptions, no source):
  - *Door left ajar:* the compressor runs without stopping and the cooler settles 2.5–6 °C above
    normal, reached with a 30–60 minute time constant; closed 2–5 hours later.
  - *Overnight compressor failure:* starts 00:00–05:00, fixed 15–90 minutes after 07:00 opening.
  - *Two exports missing in a row.*
  - Benign: a *power blip* (compressor off 10–25 minutes, restarts by itself, not labelled) and a
    *zero-sales export* (header only; that half hour's sales removed).
  - Each held-out day draws its cooler fault from {compressor, door ajar, overnight} and its export
    fault from {one missing, two in a row}, and has one power blip and one zero-sales export.
- **Matching:** a cooler alert matches an incident on the same store and cooler raised between
  `detectable_at` and 120 minutes after `ended_at`; the first is a true positive, later ones are
  repeats (counted, not false). An export alert matches the incident of its store and slot.
  Anything else is a false positive.
- **Targets on the held-out seeds (point estimates; CI fails below them):** cooler recall ≥ 0.95
  and precision ≥ 0.90; export recall ≥ 0.95 and precision ≥ 0.95; cooler median time to detect
  ≤ N + 5 minutes. Reported with F1, Wilson 95% intervals, recall per fault kind, and every miss
  and false alarm by ID.

## Alternatives considered

- **A rule on one warm reading:** fires at every defrost. **A rolling average:** a 40-minute
  defrost rising 11 °C lifts a 45-minute average to about 9 °C, so it fires too.
- **Suppressing alerts during known defrost times:** shorter N, but every cooler's schedule must be
  configured and kept right; a fault that starts during a defrost waits for it to end.
- **A learned model:** five tuning days hold five faults, too few to learn from, and the result
  would be hard to explain or audit. Choosing N from fixed candidates is the learning step.
- **Gating on F1 alone, or on 100%:** F1 hides which side failed, and a miss (food at risk) costs
  more than a false alarm (a needless check). With 20 held-out faults one miss is 95%, so a 100%
  gate fails on noise or tempts tuning on the test set.
- **Inferring a missing export from no sales:** fails on every quiet or unstaffed half hour.
- **Rules in the consumer's memory, or a stream processor:** memory is lost on a crash; Flink or
  Kafka Streams is a cluster to run for two rules.

## Why (the short version)

Each rule answers one plain question: has the cooler stayed warm longer than a defrost does, and did
the export arrive. The thresholds come from equipment manuals and the food code. Seeds 1–5 tune N;
seeds 6–25, and faults the rules never saw, say whether it holds.

## Real-life example

A wine fridge that beeps only when it stays warm, not each time the door opens; and a bank's
end-of-day file check, which counts an empty file as received but a missing one as an incident.

## Consequences

**Measured:**

- Tuning, `python3 -I sim/eval_alerts.py "$PWD" tune` (seeds 1–5, 59,449 messages through the real
  agent, Kafka and cloud service; 20:16–20:17 EST): cooler faults found 5/5 at every N; false alarms
  38 at N = 15 and 6 at N = 30 (defrosts), 0 at 45, 60 and 90. **N = 45**, the smallest with the
  highest F1 (1.0), written to `src/CloudService/appsettings.json` before any held-out seed was
  generated. Missing exports 5/5, no false alarms. Five days are few: precision 1.0, 95% interval
  [0.57, 1.0].
- Held out, `python3 -I sim/eval_alerts.py "$PWD" held-out` (seeds 6–25, 229,259 messages; 20:17–20:20
  EST; 141 s), N = 45, every target met:

  | Rule | Found | False alarms | Precision (95%) | Recall (95%) | F1 |
  | --- | --- | --- | --- | --- | --- |
  | Cooler too warm | 20/20 | 1 | 0.952 [0.773, 0.992] | 1.000 [0.839, 1.0] | 0.976 |
  | Missing export | 30/30 | 0 | 1.000 [0.886, 1.0] | 1.000 [0.886, 1.0] | 1.0 |

  By kind: compressor failure 8/8, overnight failure 5/5, door ajar 7/7; one export missing 10/10,
  two in a row 20/20. Cooler minutes to detect: median 45, max 62. Missing exports: 0 by
  construction (the rule and the label share the 15-minute grace); what it costs in wall-clock
  time is the pipeline's, not the rule's.
- **The false alarm** (STORE-021, COOLER-01, from 04:07): a power blip, benign, ran into the 04:21
  defrost before the cooler had recovered, so it stayed at or above 5 °C until 04:53, 47 minutes. A
  rule that knows only "how long" cannot tell two benign causes back to back from one fault; a
  defrost-aware rule (alternatives above) could. Not changed after the held-out run: that would tune
  on the test set.

**Harder:** the export schedule is configuration per store; a slot's file arriving late but
before the agent reads it cannot be seen in event time, so lateness needs a time-ordered replay.
A fault cut short by a repair before N minutes is never alerted: by design, since the food was
warm for less than N minutes.

**At 500 stores:** the rules read only recent events per store (an index on store, type and
event time); configuration per store, from the store's own systems.
