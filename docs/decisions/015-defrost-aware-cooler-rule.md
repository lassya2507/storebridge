# 015 — The cooler rule leaves out the defrosts the controller reports; a fresh held-out set

- **Date:** 2026-11-29
- **Status:** accepted 2026-11-30; "Frozen before tuning" written at 22:28 EST on 2026-11-29,
  before any code or run, and seeds 26–45 generated only after N was picked

## Context

ADR 014's one held-out false alarm was two benign causes back to back: a power blip ran into a
defrost, and the cooler stayed at or above 5 °C for 47 minutes. A rule that knows only how long a
cooler stays warm cannot tell that from a fault.

The cooler's controller runs the defrost, so it knows when one is on. Controllers already hold
back their own high-temperature alarm around a defrost: Carel's parameter d8 is the "high
temperature alarm bypass time after defrosting and/or door open", 60 minutes by default, and its
maximum defrost time (dP) is 30 minutes by default ([Carel controller manual
+03P220221](https://www.carel.com/documents/10191/0/%2B03P220221/0d95a582-d020-431a-aef5-a2e65fee94c7?version=1.0)).

Seeds 6–25 can no longer be held out: their results were read (ADR 014). A rule changed after
reading them, and scored on them again, would be tuned on its test set.

## Decision

1. **The cooler feed carries the controller's defrost state** as one more metric,
   `defrost_active`: its state at the start of the file, then 1 when a defrost starts and 0 when it
   ends. The edge agent passes any numeric metric through as it is, so it does not change.
2. **Rule A, defrost-aware:** as before (every reading at or above 5 °C for N minutes; a cold
   reading ends the run), except that time inside a reported defrost does not count toward N.
   A defrost counts for at most 40 minutes from its start; past that, the heater is stuck or the
   controller is wrong, and the time counts again. A value other than 0 or 1 is ignored. A cooler
   whose feed has no defrost rows gets the rule as before.
3. **Nothing is excused after a defrost ends.** The simulated defrost ends cold, with no pull-down
   tail, so an allowance like Carel's d8 could not be tested here. A real site with a slow
   pull-down would need one.
4. **Seeds 6–25 become tuning data; seeds 26–45 are the new held-out set**, with one fault never
   used for tuning: a stuck defrost, the case this rule could get wrong.

## Frozen before tuning

- **N candidates:** 15, 30, 45, 60, 90 minutes. **Pick:** the highest cooler F1 on the tuning
  seeds; a tie goes to the smaller N.
- **Longest defrost counted:** 40 minutes: Heatcraft's air-defrost default (ADR 014), the longest
  of the defaults found; Carel's and Polar King's are 30.
- **Tuning:** seeds 1–5 as before, and seeds 6–25 with ADR 014's held-out faults (door ajar,
  overnight failure, two exports missing in a row, a power blip, a zero-sales export).
- **Held out:** seeds 26–45, generated only after N is chosen, with ADR 014's held-out faults and,
  never seen in tuning, a **stuck defrost** (an assumption, no source): the first scheduled defrost
  of the faulted cooler at or after a time drawn from 06:00–14:00 does not end. Its heater stays
  on and the controller keeps reporting the defrost until a technician fixes it 60–180 minutes
  after it should have ended. The cooler rises as in a defrost and holds that peak until the fix,
  then recovers as after a repair. It is labelled from the minute the defrost should have ended.
  Each held-out day draws its cooler fault from {compressor, door ajar, overnight, stuck defrost}.
- **Matching and targets:** as ADR 014. Cooler recall ≥ 0.95 and precision ≥ 0.90; export recall
  and precision ≥ 0.95; cooler median time to detect ≤ N + 5 minutes. Reported with F1, Wilson 95%
  intervals, recall per fault kind (stuck defrost among them), and every miss and false alarm.

## Alternatives considered

- **A longer N:** no false alarm at N = 60 or 90 on the tuning seeds, but every fault waits longer,
  and a blip running into a defrost can still outlast any N.
- **Excusing defrosts from a configured schedule:** each cooler's times must be typed in and kept
  right; the controller's own report is what actually happened, a manual defrost included.
- **Learning each cooler's defrost times from its history:** needs weeks of readings per cooler;
  the simulator writes one day.
- **Scoring the new rule on seeds 6–25 again:** those results are already known, so it would look
  better than it is.

## Why (the short version)

A defrost is warm on purpose, and the controller says when it is on, so the rule stops counting
while it is. It counts again after 40 minutes, so a defrost that never ends still raises an alert.
The old held-out seeds have been seen; new ones say whether the change holds.

## Real-life example

Shop refrigeration controllers do the same with their own alarm: Carel's d8 holds the
high-temperature alarm back during and after a defrost. A smoke alarm's hush button is the same
idea: it goes quiet for a few minutes while you cook, then listens again.

## Consequences

**Measured:**

- Tuning, `python3 -I sim/eval_alerts.py "$PWD" tune` (seeds 1–25, 289,158 messages through the
  real agent, Kafka and cloud service; 22:42–22:47 EST; 310 s): cooler faults found 25/25 at every
  N up to 60, 24/25 at 90. False alarms 11 at N = 15 and 1 at N = 30, 0 at 45, 60 and 90.
  **N = 45**, unchanged. All 11 at N = 15 are power blips, one of them running across a defrost
  and staying warm 20 minutes after it ended. With the old rule these 25 days had one false alarm
  at N = 45 (ADR 014's).
- Held out, `python3 -I sim/eval_alerts.py "$PWD" held-out` (seeds 26–45, generated after the
  pick, 226,400 messages; 22:47–22:51 EST; 193 s), N = 45, every target met:

  | Rule | Found | False alarms | Precision (95%) | Recall (95%) | F1 |
  | --- | --- | --- | --- | --- | --- |
  | Cooler too warm | 20/20 | 0 | 1.000 [0.839, 1.0] | 1.000 [0.839, 1.0] | 1.0 |
  | Missing export | 26/26 | 0 | 1.000 [0.871, 1.0] | 1.000 [0.871, 1.0] | 1.0 |

  By kind: stuck defrost 6/6, compressor failure 4/4, overnight failure 5/5, door ajar 5/5; one
  export missing 14/14, two in a row 12/12. Cooler minutes to detect: median 47.5, max 89 (ADR
  014's: 45 and 62).
- **What this shows, and what it does not.** No false alarm in 20 days against ADR 014's one in
  20: the intervals overlap, so this does not show precision improved. It shows the known false
  alarm's shape is handled (a test pins it) and that a defrost that never ends is still caught.
  The cost is time: a fault that overlaps a defrost waits for it, up to 40 minutes.
- **The defrost signal did not let N drop:** every false alarm at N = 15 and 30 is a power blip,
  and nothing in the feed says the power went off.

**Harder:** the feed must carry the controller's defrost state; a site whose monitoring does not
gets ADR 014's rule. One cap serves every cooler. A real pull-down after a defrost would need an
allowance like Carel's d8, and readings to set it.

**At 500 stores:** each cooler's cap comes from its own controller's settings, and a power
outage signal (from the controller or the store's meter) would be the next thing to read.
