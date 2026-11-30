"""Incident labels: the answer key the alert evaluation grades against.

This schema is fixed *before* any alert rule exists, deliberately. If we wrote the rules
first we would be tempted to shape the labels around whatever the rules happen to detect,
and the evaluation would measure nothing.

Nothing in this module is ever read by the edge agent. Labels are written to a separate
directory tree (`truth/`) from the data feeds (`feeds/`); see `sim/run.py`.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, asdict
from datetime import datetime
from typing import Any

# Cold holding limit for time/temperature-control-for-safety food: 5 °C (41 °F).
# Source: US FDA Food Code, section 3-501.16. Public domain.
# https://www.fda.gov/food/fda-food-code
COLD_HOLDING_LIMIT_C = 5.0

KIND_COOLER_WARM = "cooler_warm"
KIND_MISSING_EXPORT = "missing_export"

SEVERITY_WARNING = "warning"
SEVERITY_CRITICAL = "critical"


@dataclass(frozen=True)
class Incident:
    """One thing that actually went wrong, with the times needed to score detection.

    The three timestamps are not interchangeable and the distinction is the whole point
    of this schema:

    `started_at`
        When the physical fault began — a cooler door propped open, a till process dying.
        Nothing in the data shows this yet.
    `detectable_at`
        The timestamp of the first emitted record that *could* reveal the fault: the first
        cooler reading at or above the limit, or the end of the window in which a missing
        export should have arrived. Computed from the data we actually wrote, never
        modelled, so the label cannot drift away from the file it describes.
    `ended_at`
        When the fault was resolved. `None` means still open when the day ended.

    Time to detect is measured from `detectable_at`, not `started_at`. Measuring from
    `started_at` would penalise a rule for the minutes during which the evidence did not
    yet exist — the cooler takes time to warm up, and no rule can beat physics.
    """

    incident_id: str
    store_id: str
    kind: str
    severity: str
    asset_id: str
    started_at: datetime
    detectable_at: datetime
    ended_at: datetime | None
    # Kind-specific facts an evaluation may want to slice on, e.g. peak temperature
    # reached, the limit in force, which export slot was skipped.
    ground_truth: dict[str, Any] = field(default_factory=dict)

    def to_json(self) -> dict[str, Any]:
        d = asdict(self)
        for key in ("started_at", "detectable_at", "ended_at"):
            value = d[key]
            d[key] = value.isoformat() if value is not None else None
        return d


@dataclass(frozen=True)
class BenignExcursion:
    """A threshold breach that is *not* a fault, disclosed so precision means something.

    Real refrigeration defrosts on a cycle, and the air temperature rises above the cold
    holding limit for a few minutes while it does. The food is fine; the reading is not a
    problem. If every breach in the data were an incident, a rule that alerted on a single
    warm reading would score perfect precision, and we would learn nothing about it.

    These are listed in the truth file so a reader can see the breaches are intentional and
    unlabelled by design. A rule that requires a *sustained* breach ignores them; a naive
    rule fires and is correctly charged a false positive.
    """

    store_id: str
    asset_id: str
    cause: str
    started_at: datetime
    ended_at: datetime
    peak_c: float

    def to_json(self) -> dict[str, Any]:
        d = asdict(self)
        d["started_at"] = self.started_at.isoformat()
        d["ended_at"] = self.ended_at.isoformat()
        return d


def write_truth_file(
    path,
    *,
    generated_for_date: str,
    seed: int,
    incidents: list[Incident],
    benign: list[BenignExcursion],
    benign_exports: list[dict] | None = None,
) -> None:
    """Write the answer key. One file per simulated day, outside the agent's feed tree."""
    payload = {
        "data": "simulated",
        "schema_version": 1,
        "date": generated_for_date,
        "seed": seed,
        "cold_holding_limit_c": COLD_HOLDING_LIMIT_C,
        "cold_holding_limit_source": "US FDA Food Code 3-501.16 (41 °F / 5 °C)",
        "note": (
            "Ground truth for alert evaluation. The edge agent must never read this file. "
            "benign_excursions are threshold breaches that are deliberately NOT incidents."
        ),
        "incidents": [i.to_json() for i in incidents],
        "benign_excursions": [b.to_json() for b in benign],
        # Exports that came with no rows: not incidents, so a rule that reads no sales as a
        # missing export is charged a false positive for each.
        "benign_exports": benign_exports or [],
    }
    path.write_text(json.dumps(payload, indent=2) + "\n")
