"""Staff shifts for one store-day: what the store's scheduling system holds.

The edge agent never reads this file. It reaches the same data only through the scheduling API
(sim/scheduling_api.py), as it would a real workforce-management system. Simulated data: employee
IDs are pseudonymous and describe no real person.
"""

from __future__ import annotations

import json
import random
from datetime import date as Date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

STORE_TIME_ZONE = ZoneInfo("Europe/London")

# ASSUMPTION: a mid-size grocery store's rota, in store-local time: (role, start, end, how many).
# Not measured; no public source we have carries store staffing.
ROTA = [
    ("manager", time(6, 30), time(14, 30), 1),
    ("manager", time(14, 0), time(22, 30), 1),
    ("stock", time(6, 0), time(14, 0), 2),
    ("cashier", time(7, 0), time(15, 0), 3),
    ("cashier", time(11, 0), time(15, 0), 1),
    ("cashier", time(14, 0), time(22, 0), 4),
    ("cashier", time(16, 0), time(20, 0), 1),
    ("deli", time(8, 0), time(16, 0), 1),
    ("deli", time(13, 0), time(21, 0), 1),
]
# ASSUMPTION: staff on the store's books, the rota published a week ahead, and one or two shifts
# cancelled on the day (a call-out), each covered by someone not already working.
EMPLOYEES_PER_STORE = 24
PUBLISHED_DAYS_AHEAD = 7
CALL_OUTS_PER_DAY = (1, 2)


def utc_text(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_shifts(rng: random.Random, day: Date, store_id: str) -> list[dict]:
    """Every version of the day's shifts as the scheduling system ends the day holding them."""
    local = lambda t: datetime.combine(day, t, STORE_TIME_ZONE)  # noqa: E731
    published = local(time(17, 0)) - timedelta(days=PUBLISHED_DAYS_AHEAD)
    staff = [f"EMP-{store_id[-3:]}{n:03d}" for n in range(1, EMPLOYEES_PER_STORE + 1)]
    rng.shuffle(staff)

    shifts = []
    for role, start, end, count in ROTA:
        for _ in range(count):
            # Rotas are rarely all on the hour: a quarter-hour either way, sometimes.
            starts = local(start) + timedelta(minutes=rng.choice([-15, 0, 0, 15]))
            ends = local(end) + timedelta(minutes=rng.choice([-15, 0, 0, 15]))
            shifts.append({
                "shift_id": f"SH-{store_id}-{day:%Y%m%d}-{len(shifts) + 1:03d}",
                "store_id": store_id,
                "employee_id": staff[len(shifts)],
                "role": role,
                "starts_at": starts.isoformat(),
                "ends_at": ends.isoformat(),
                "status": "scheduled",
                "updated_at": utc_text(published),
            })

    # A call-out comes in one to three hours before the shift; someone free covers it shortly after.
    free = staff[len(shifts):]
    later = [s for s in shifts if datetime.fromisoformat(s["starts_at"]) >= local(time(9, 0))]
    for cancelled in rng.sample(later, rng.randint(*CALL_OUTS_PER_DAY)):
        called_at = datetime.fromisoformat(cancelled["starts_at"]) - timedelta(minutes=rng.randint(60, 180))
        cancelled.update(status="cancelled", updated_at=utc_text(called_at))
        shifts.append({**cancelled,
                       "shift_id": f"SH-{store_id}-{day:%Y%m%d}-{len(shifts) + 1:03d}",
                       "employee_id": free.pop(),
                       "status": "scheduled",
                       "updated_at": utc_text(called_at + timedelta(minutes=rng.randint(5, 40)))})
    return shifts


def write_shifts(path: Path, day: Date, store_id: str, shifts: list[dict]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({
        "data": "simulated",
        "store_id": store_id,
        "date": day.isoformat(),
        "shifts": shifts,
    }, indent=2) + "\n", encoding="utf-8")
    return path
