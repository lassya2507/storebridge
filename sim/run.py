"""Store-chain simulator: produces one store-day of the data a real store emits.

Run:
    python -m sim.run --seed 1 --date 2026-11-23

Writes two separate trees, and the separation is deliberate:

    data/out/feeds/<date>/<store>/pos/*.csv       the edge agent reads these
    data/out/feeds/<date>/<store>/sensors/*.csv   the edge agent reads these
    data/out/systems/<date>/<store>/shifts.json   the scheduling API serves this; the agent
                                                  reaches it only through that API
    data/out/truth/<date>/incidents.json          only the evaluation reads this
    data/out/truth/<date>/manifest.json           run metadata, for people and the evaluation

Timing and volume parameters come from the fitted profiles in sim/profiles/, each of
which carries its own provenance block. Parameters we could not measure are marked
ASSUMPTION below and listed in the manifest, so no number here is mistaken for a
measurement. See docs/decisions/003 and 004.
"""

from __future__ import annotations

import argparse
import csv
import itertools
import json
import math
import random
from datetime import date as Date, datetime, timedelta
from pathlib import Path

from sim.incidents import (
    COLD_HOLDING_LIMIT_C,
    KIND_COOLER_WARM,
    KIND_MISSING_EXPORT,
    SEVERITY_CRITICAL,
    SEVERITY_WARNING,
    BenignExcursion,
    Incident,
    write_truth_file,
)
from sim.schedule import build_shifts, write_shifts

REPO_ROOT = Path(__file__).resolve().parent.parent
PROFILE_DIR = REPO_ROOT / "sim" / "profiles"

# --- Store operating parameters -------------------------------------------------------
# ASSUMPTION: a mid-size grocery store's hours and export cadence. Not measured; no
# source we have carries store opening times or till export schedules.
OPEN_HOUR = 7
CLOSE_HOUR = 22
EXPORT_EVERY_MINUTES = 30
# Grace period before a late export counts as detectably missing.
EXPORT_GRACE_MINUTES = 15
# ASSUMPTION: customers per store-day.
CUSTOMERS_PER_DAY = 900

# --- Basket composition and checkout hours -------------------------------------------
# MEASURED from dunnhumby "The Complete Journey" receipts. Lines per basket and units per
# line are sampled from the measured histograms, not from a fitted curve: a lognormal fitted
# to the same baskets misses the p99 by 27% (75 lines against 59), while sampling the
# histogram is exact by construction.
BASKET_PROFILE = "dunnhumby_complete_journey.profile.json"

# --- Unit price -----------------------------------------------------------------------
# Price level comes from the authored catalogue below; PRICE_SIGMA/3 adds within-product
# variation around each catalogue price.
#
# Honest limit, measured on the output: the median matches UCI's 2.10 but the p90 is about a
# third below UCI's 7.95 (values in PROGRESS.md). Not a defect to fix: UCI's tail is a giftware
# wholesaler's, and a grocery basket has fewer high-value lines.
PRICE_SIGMA = 1.039

# --- Cooler thermal model -------------------------------------------------------------
# MODELLED, not fitted: no public dataset of supermarket cooler telemetry was found.
# Shape and constants are physically reasonable and disclosed as a model.
COOLER_BASELINE_C = 3.0          # mid-range holding temperature, below the 5 °C limit
COOLER_CYCLE_MINUTES = 35        # compressor on/off period
COOLER_CYCLE_AMPLITUDE_C = 1.1
COOLER_SENSOR_NOISE_C = 0.15     # gaussian, per reading
COOLER_READING_SECONDS = 60
# Defrost is benign but warm, and SOURCED (ADR 014): four a day, six hours apart, and "the interior
# temperature may rise 10°F to 20°F" (Polar King's sequence of operation); a 20-minute defrost in
# Heatcraft's unit cooler manual, 30 (electric) and 40 (air) minutes by default in its Beacon II
# controller. Each cooler draws its own length and rise from these ranges.
DEFROST_EVERY_HOURS = 6
DEFROST_MINUTES_RANGE = (20, 40)
DEFROST_RISE_C_RANGE = (5.6, 11.1)   # 10-20 °F
AMBIENT_C = 22.0                 # store floor temperature a failed cooler drifts toward
FAULT_TAU_MINUTES = 95.0         # Newton's law of cooling time constant while faulted
RECOVERY_TAU_MINUTES = 22.0      # faster once the compressor is running again

# Minimal grocery catalogue, hand-written. Deliberately not lifted from a real product
# database: real names would add a share-alike licence (Open Food Facts is ODbL) for
# cosmetic gain. `chilled` items are the ones a warm cooler puts at risk.
PRODUCTS: list[tuple[str, str, float, bool]] = [
    ("4011", "BANANAS LOOSE PER KG", 1.45, False),
    ("4065", "GREEN BELL PEPPER EACH", 0.89, False),
    ("4225", "AVOCADO HASS EACH", 1.75, False),
    ("3082", "APPLES GALA 1KG BAG", 2.99, False),
    ("4664", "CARROTS 1KG", 1.10, False),
    ("4087", "TOMATOES ON THE VINE 500G", 2.45, False),
    ("7011", "WHOLE MILK 2 LITRE", 1.65, True),
    ("7012", "SEMI SKIMMED MILK 2 LITRE", 1.65, True),
    ("7020", "GREEK YOGURT 500G", 2.25, True),
    ("7031", "MATURE CHEDDAR 400G", 4.50, True),
    ("7044", "SALTED BUTTER 250G", 2.35, True),
    ("7055", "FREE RANGE EGGS BOX OF 12", 3.40, True),
    ("7101", "CHICKEN BREAST FILLETS 600G", 6.25, True),
    ("7112", "PORK SAUSAGES 454G", 3.15, True),
    ("7120", "SMOKED BACON 300G", 3.80, True),
    ("7134", "BEEF MINCE 5 PERCENT FAT 500G", 5.45, True),
    ("7150", "SALMON FILLETS 240G", 5.90, True),
    ("7201", "FRESH ORANGE JUICE 1 LITRE", 2.20, True),
    ("7215", "HUMMUS 200G", 1.60, True),
    ("7230", "COOKED HAM SLICES 200G", 2.75, True),
    ("8010", "WHITE SLICED BREAD 800G", 1.20, False),
    ("8022", "WHOLEMEAL SEEDED LOAF 800G", 1.55, False),
    ("8040", "CROISSANTS PACK OF 4", 1.80, False),
    ("9010", "PENNE PASTA 500G", 0.95, False),
    ("9015", "BASMATI RICE 1KG", 2.60, False),
    ("9022", "CHOPPED TOMATOES 400G TIN", 0.65, False),
    ("9030", "BAKED BEANS 415G", 0.85, False),
    ("9041", "OLIVE OIL 500ML", 4.20, False),
    ("9055", "GRANULATED SUGAR 1KG", 1.05, False),
    ("9060", "CORNFLAKES 500G", 2.10, False),
    ("9075", "GROUND COFFEE 227G", 3.95, False),
    ("9080", "TEA BAGS 80 PACK", 2.50, False),
    ("9400", "DARK CHOCOLATE 100G", 1.35, False),
    ("9410", "SALTED CRISPS 6 PACK", 1.75, False),
    ("9500", "STILL WATER 6 X 1.5 LITRE", 2.40, False),
    ("9510", "SPARKLING LEMONADE 2 LITRE", 1.15, False),
    ("9700", "TOILET TISSUE 9 ROLL", 4.75, False),
    ("9710", "WASHING UP LIQUID 500ML", 1.30, False),
    ("9720", "LAUNDRY DETERGENT 1.5 LITRE", 5.25, False),
    ("9800", "KITCHEN FOIL 10M", 1.90, False),
]

# Measured defect rates, straight from online_retail_ii.profile.json. These are what
# item 3's quarantine is graded against: they are real rates from a real export, not
# rates we invented.
DEFECTS = {
    "missing_customer_id": 0.22767,
    "negative_quantity": 0.02150,
    "cancellation_invoice": 0.01826,
    "exact_duplicate_row": 0.01137,
    "non_positive_price": 0.00582,
    "blank_description": 0.00411,
    "non_numeric_stockcode": 0.00571,
}
# In the real export negative quantities are MOSTLY the cancellations: 2.150% of rows are
# negative while 1.826% are cancellation rows, leaving 0.324% negative for other reasons
# (damages, keying errors, manual corrections). Cancellations already force a negative
# quantity here, so applying the full 2.150% on top of them would nearly double the
# negatives. The independent rate is the difference.
NEGATIVE_NOT_CANCELLATION = DEFECTS["negative_quantity"] - DEFECTS["cancellation_invoice"]

# Real examples, with their measured frequencies as weights.
NON_NUMERIC_STOCKCODES = [
    ("POST", 2122), ("DOT", 1446), ("M", 1421), ("C2", 282), ("D", 177),
    ("S", 104), ("BANK CHARGES", 102), ("ADJUST", 67), ("AMAZONFEE", 43),
]

POS_COLUMNS = [
    "Invoice", "StockCode", "Description", "Quantity",
    "InvoiceDate", "Price", "Customer ID", "Country",
]


def stream(seed: int, name: str) -> random.Random:
    """One independent random stream per concern.

    Seeding each concern separately means adding a cooler reading cannot shift the POS
    numbers, so a change to one part of the simulator does not silently invalidate every
    figure we have already recorded from another part.
    """
    return random.Random(f"{seed}:{name}")


def load_profile(name: str) -> dict:
    return json.loads((PROFILE_DIR / name).read_text())


def hour_weights(profile: dict, day: Date) -> list[float]:
    """Share of the day's checkouts in each hour, measured from dunnhumby receipts."""
    key = "weekend" if day.weekday() >= 5 else "weekday"
    return profile["hour_weights"][key]


def histogram_sampler(counts: dict[str, int]) -> tuple[list[int], list[int]]:
    """Values and cumulative weights, so rng.choices samples a measured histogram."""
    return [int(v) for v in counts], list(itertools.accumulate(counts.values()))


# --------------------------------------------------------------------------------------
# Point of sale
# --------------------------------------------------------------------------------------

def arrival_minutes(rng: random.Random, weights: list[float], day: Date, n: int) -> list[int]:
    """Pick n arrival times (minutes past midnight) within opening hours."""
    open_hours = list(range(OPEN_HOUR, CLOSE_HOUR))
    open_weights = [weights[h] for h in open_hours]
    hours = rng.choices(open_hours, weights=open_weights, k=n)
    # Minute resolution, matching the real export: the measured profile found exactly one
    # distinct seconds value in 1,067,371 rows, i.e. tills record to the minute.
    return sorted(h * 60 + rng.randrange(60) for h in hours)


def build_baskets(seed: int, day: Date, store_id: str, profile: dict) -> list[dict]:
    rng = stream(seed, f"pos:{store_id}")
    weights = hour_weights(profile, day)
    sizes, size_weights = histogram_sampler(profile["basket_lines"]["counts"])
    units, unit_weights = histogram_sampler(profile["quantity_per_line"]["counts"])
    minutes = arrival_minutes(rng, weights, day, CUSTOMERS_PER_DAY)
    baskets = []
    for i, minute in enumerate(minutes, start=1):
        size = rng.choices(sizes, cum_weights=size_weights)[0]
        is_cancellation = rng.random() < DEFECTS["cancellation_invoice"]
        invoice = f"{'C' if is_cancellation else ''}{store_id[-3:]}{day.strftime('%j')}{i:05d}"
        customer_id = "" if rng.random() < DEFECTS["missing_customer_id"] else str(
            rng.randrange(10000, 99999)
        )
        lines = []
        for _ in range(size):
            code, description, base_price, _chilled = rng.choice(PRODUCTS)
            quantity = rng.choices(units, cum_weights=unit_weights)[0]
            # Price varies around the catalogue price, shaped by the fitted distribution.
            price = round(base_price * rng.lognormvariate(0, PRICE_SIGMA / 3), 2)

            if rng.random() < DEFECTS["blank_description"]:
                description = ""
            if rng.random() < DEFECTS["non_numeric_stockcode"]:
                codes, freqs = zip(*NON_NUMERIC_STOCKCODES)
                code = rng.choices(codes, weights=freqs, k=1)[0]
            if rng.random() < DEFECTS["non_positive_price"]:
                price = 0.00
            if is_cancellation or rng.random() < NEGATIVE_NOT_CANCELLATION:
                quantity = -quantity

            lines.append({
                "Invoice": invoice,
                "StockCode": code,
                "Description": description,
                "Quantity": quantity,
                "InvoiceDate": (
                    datetime.combine(day, datetime.min.time())
                    + timedelta(minutes=minute)
                ).strftime("%Y-%m-%d %H:%M:%S"),
                "Price": f"{price:.2f}",
                "Customer ID": customer_id,
                "Country": "United Kingdom",
            })
            # Exact duplicate rows occur in the real export at a measured 1.137%.
            if rng.random() < DEFECTS["exact_duplicate_row"]:
                lines.append(dict(lines[-1]))

        baskets.append({"minute": minute, "lines": lines})
    return baskets


def export_slots(day: Date) -> list[datetime]:
    """The times the till writes a file: every 30 minutes through opening hours."""
    start = datetime.combine(day, datetime.min.time()) + timedelta(hours=OPEN_HOUR)
    end = datetime.combine(day, datetime.min.time()) + timedelta(hours=CLOSE_HOUR)
    slots, t = [], start + timedelta(minutes=EXPORT_EVERY_MINUTES)
    while t <= end:
        slots.append(t)
        t += timedelta(minutes=EXPORT_EVERY_MINUTES)
    return slots


def write_pos_exports(
    out_dir: Path, day: Date, store_id: str, baskets: list[dict], skip_slots: set[datetime],
    quiet_slot: datetime | None = None,
) -> tuple[int, int]:
    """Write one CSV per export slot. Returns (files written, rows written).

    A skipped slot's file is never written (the missing-export incident). The quiet slot's file
    is written with its header only: nobody bought anything that half hour (benign, held out).
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    midnight = datetime.combine(day, datetime.min.time())
    files = rows = 0
    for slot in export_slots(day):
        window_start = slot - timedelta(minutes=EXPORT_EVERY_MINUTES)
        in_window = [] if slot == quiet_slot else [
            line
            for b in baskets
            if window_start <= midnight + timedelta(minutes=b["minute"]) < slot
            for line in b["lines"]
        ]
        if slot in skip_slots:
            continue  # the missing-export incident: the file is simply never written
        path = out_dir / f"pos_{store_id}_{slot.strftime('%Y%m%d_%H%M')}.csv"
        with path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=POS_COLUMNS)
            writer.writeheader()
            writer.writerows(in_window)
        files += 1
        rows += len(in_window)
    return files, rows


# --------------------------------------------------------------------------------------
# Cooler sensors
# --------------------------------------------------------------------------------------

def defrost_offset(minute: int, phase: int, length: int, rise: float) -> tuple[float, bool]:
    """Benign warm excursion. Returns (offset in °C, whether a defrost is active)."""
    period = DEFROST_EVERY_HOURS * 60
    into = (minute - phase) % period
    if 0 <= into < length:
        # Rise and fall across the defrost window.
        return rise * math.sin(math.pi * into / length), True
    return 0.0, False


def door_offset(minute: int, start: int, close: int, plateau: float, tau: float) -> float:
    """A door left ajar: warm air leaks in and the cooler settles `plateau` above normal; once shut, it recovers."""
    if minute < start:
        return 0.0
    if minute < close:
        return plateau * (1.0 - math.exp(-(minute - start) / tau))
    at_close = plateau * (1.0 - math.exp(-(close - start) / tau))
    return at_close * math.exp(-(minute - close) / RECOVERY_TAU_MINUTES)


def fault_offset(minute: int, start: int, repair: int | None) -> float:
    """Newton's law of cooling: warm toward ambient, then recover once repaired."""
    if minute < start:
        return 0.0
    if repair is None or minute < repair:
        elapsed = minute - start
        return (AMBIENT_C - COOLER_BASELINE_C) * (1.0 - math.exp(-elapsed / FAULT_TAU_MINUTES))
    peak = (AMBIENT_C - COOLER_BASELINE_C) * (
        1.0 - math.exp(-(repair - start) / FAULT_TAU_MINUTES)
    )
    return peak * math.exp(-(minute - repair) / RECOVERY_TAU_MINUTES)


def build_cooler_series(
    seed: int, day: Date, store_id: str, asset_id: str,
    fault: tuple[int, int | None] | None,
    *,
    door: tuple[int, int, float, float] | None = None,
    blip: tuple[int, int] | None = None,
    stuck: tuple[int, int] | None = None,
) -> tuple[list[dict], list[BenignExcursion], list[dict], tuple[int, int, int] | None]:
    """One cooler's day: its readings, its benign warm spells, its controller's defrost states.

    `fault`: a compressor failure (start, repair) in minutes after midnight. `door`: a door left
    ajar (start, close, plateau °C, time constant). `blip`: a power blip (off, back on), benign.
    `stuck`: a stuck defrost (ADR 015): the first defrost starting at or after `stuck[0]` keeps its
    heater on until `stuck[1]` minutes after it should have ended; returned as (start, should
    have ended, fixed). A defrost inside a fault's window is part of that incident, so it is not
    disclosed as benign. The states are the controller's: its state at midnight, then each change.
    """
    rng = stream(seed, f"cooler:{store_id}:{asset_id}")
    cycle_phase = rng.randrange(COOLER_CYCLE_MINUTES)
    defrost_phase = rng.randrange(DEFROST_EVERY_HOURS * 60)
    defrost_minutes = rng.randint(*DEFROST_MINUTES_RANGE)
    defrost_rise = rng.uniform(*DEFROST_RISE_C_RANGE)
    midnight = datetime.combine(day, datetime.min.time())
    stuck_window = None
    if stuck:
        period = DEFROST_EVERY_HOURS * 60
        start = defrost_phase + -(-(stuck[0] - defrost_phase) // period) * period  # the first at or after stuck[0]
        stuck_window = (start, start + defrost_minutes, start + defrost_minutes + stuck[1])
    # Minutes that belong to a labelled incident: from its start to 120 minutes after it ends,
    # the window an alert is matched in (ADR 014).
    if fault:
        incident = (fault[0], (fault[1] if fault[1] is not None else 24 * 60) + 120)
    elif door:
        incident = (door[0], door[1] + 120)
    elif stuck_window:
        incident = (stuck_window[1], stuck_window[2] + 120)
    else:
        incident = None

    readings: list[dict] = []
    states: list[dict] = []
    excursions: list[BenignExcursion] = []
    open_excursion: dict | None = None
    was_defrosting: bool | None = None

    step = COOLER_READING_SECONDS // 60 or 1
    for minute in range(0, 24 * 60, step):
        # A compressor running without stopping (the door ajar) no longer cycles on and off.
        ajar = door is not None and door[0] <= minute < door[1]
        cycle = 0.0 if ajar else COOLER_CYCLE_AMPLITUDE_C * math.sin(
            2 * math.pi * ((minute + cycle_phase) % COOLER_CYCLE_MINUTES) / COOLER_CYCLE_MINUTES
        )
        d_offset, defrosting = defrost_offset(minute, defrost_phase, defrost_minutes, defrost_rise)
        if stuck_window and stuck_window[0] <= minute < stuck_window[2]:
            # The heater stays on: the cooler rises as in a defrost, then holds that peak.
            into = min(minute - stuck_window[0], defrost_minutes / 2)
            d_offset, defrosting = defrost_rise * math.sin(math.pi * into / defrost_minutes), True
        elif stuck_window and minute >= stuck_window[2]:
            d_offset += defrost_rise * math.exp(-(minute - stuck_window[2]) / RECOVERY_TAU_MINUTES)
        f_offset = fault_offset(minute, *fault) if fault else 0.0
        f_offset += door_offset(minute, *door) if door else 0.0
        f_offset += fault_offset(minute, *blip) if blip else 0.0
        temperature = COOLER_BASELINE_C + cycle + d_offset + f_offset
        reading = round(temperature + rng.gauss(0.0, COOLER_SENSOR_NOISE_C), 2)
        ts = midnight + timedelta(minutes=minute)
        readings.append({
            "timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "store_id": store_id,
            "asset_id": asset_id,
            "metric": "air_temperature_c",
            "value": f"{reading:.2f}",
        })
        if defrosting != was_defrosting:
            states.append({"timestamp": readings[-1]["timestamp"], "store_id": store_id, "asset_id": asset_id,
                           "metric": "defrost_active", "value": "1" if defrosting else "0"})
            was_defrosting = defrosting

        # Track defrost windows so they can be disclosed as benign, not scored as faults.
        if defrosting and open_excursion is None:
            open_excursion = {"start": ts, "peak": reading}
        elif defrosting and open_excursion is not None:
            open_excursion["peak"] = max(open_excursion["peak"], reading)
        elif not defrosting and open_excursion is not None:
            if open_excursion["peak"] >= COLD_HOLDING_LIMIT_C:
                excursions.append(BenignExcursion(
                    store_id=store_id,
                    asset_id=asset_id,
                    cause="scheduled_defrost",
                    started_at=open_excursion["start"],
                    ended_at=ts,
                    peak_c=round(open_excursion["peak"], 2),
                ))
            open_excursion = None

    if incident:
        lo, hi = (midnight + timedelta(minutes=m) for m in incident)
        excursions = [e for e in excursions if not (e.started_at < hi and lo < e.ended_at)]
    if blip:
        # The power blip's warm spell, if it crossed the limit: from its first warm reading to its last.
        warm = [(datetime.strptime(r["timestamp"], "%Y-%m-%dT%H:%M:%SZ"), float(r["value"]))
                for r in readings[blip[0] // step:(blip[1] + 60) // step]]
        warm = [(ts, v) for ts, v in warm if v >= COLD_HOLDING_LIMIT_C]
        if warm:
            excursions.append(BenignExcursion(
                store_id=store_id, asset_id=asset_id, cause="power_blip",
                started_at=warm[0][0], ended_at=warm[-1][0] + timedelta(minutes=step),
                peak_c=round(max(v for _, v in warm), 2)))
    return readings, excursions, states, stuck_window


def write_cooler_csv(out_dir: Path, store_id: str, asset_id: str, readings: list[dict], states: list[dict]) -> Path:
    """Readings and defrost states in one file, in time order; a reading first when both share a minute."""
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"cooler_{store_id}_{asset_id}.csv"
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(
            fh, fieldnames=["timestamp", "store_id", "asset_id", "metric", "value"]
        )
        writer.writeheader()
        writer.writerows(sorted(readings + states, key=lambda r: r["timestamp"]))  # stable: readings first
    return path


# --------------------------------------------------------------------------------------
# Generation
# --------------------------------------------------------------------------------------

def _minutes_at_risk(readings: list[dict], fault_start: datetime) -> int:
    """Readings at or above the limit from the fault's start until it recovers.

    Counting every breach in the day would fold in scheduled defrosts that have nothing
    to do with this fault, overstating how long the food was actually at risk.
    """
    count = 0
    started = False
    for r in readings:
        ts = datetime.strptime(r["timestamp"], "%Y-%m-%dT%H:%M:%SZ")
        if ts < fault_start:
            continue
        above = float(r["value"]) >= COLD_HOLDING_LIMIT_C
        if above:
            count += 1
            started = True
        elif started:
            break  # recovered below the limit; later breaches are a different cause
    return count


def generate_store_day(seed: int, day: Date, store_id: str, feeds_root: Path, held_out: bool = False,
                       stuck_defrost: bool = False) -> dict:
    """One store's day. `held_out` adds the faults and benign cases kept out of tuning (ADR 014);
    `stuck_defrost` adds the stuck defrost to the held-out faults drawn from (ADR 015).

    The held-out draws come from a stream of their own, so the base plan, and every number
    recorded from it, is the same with or without them. Without `stuck_defrost` the held-out
    draws are the same as before it existed, so seeds 6-25 are the days ADR 014 scored.
    """
    plan = stream(seed, f"incidents:{store_id}")
    variant = stream(seed, f"held-out:{store_id}") if held_out else None

    coolers = ["COOLER-01", "COOLER-02"]
    incidents: list[Incident] = []
    benign: list[BenignExcursion] = []
    quiet_exports: list[dict] = []
    midnight = datetime.combine(day, datetime.min.time())

    # --- cooler fault -----------------------------------------------------------------
    faulted = plan.choice(coolers)
    fault_start = plan.randrange(11 * 60, 18 * 60)        # during trading hours
    fault_repair = fault_start + plan.randrange(70, 190)  # someone notices and fixes it
    cause, door, blip, stuck = "compressor_failure", None, None, None
    if variant:
        # ASSUMPTIONS, no source (ADRs 014, 015): how each held-out fault and blip behaves.
        causes = ["compressor_failure", "door_ajar", "compressor_failure_overnight"]
        cause = variant.choice(causes + ["stuck_defrost"] if stuck_defrost else causes)
        if cause == "compressor_failure_overnight":
            fault_start = variant.randrange(0, 5 * 60)                       # nobody in the store
            fault_repair = OPEN_HOUR * 60 + variant.randrange(15, 91)         # found after opening
        elif cause == "door_ajar":
            fault_repair = fault_start + variant.randrange(120, 301)          # shut 2-5 hours later
            door = (fault_start, fault_repair, variant.uniform(2.5, 6.0), variant.uniform(30.0, 60.0))
        elif cause == "stuck_defrost":
            # The first defrost from 06:00-14:00 on, fixed 1-3 hours after it should have ended.
            stuck = (variant.randrange(6 * 60, 14 * 60), variant.randrange(60, 181))
        blip_start = variant.randrange(0, 24 * 60 - 90)
        blip = (blip_start, blip_start + variant.randrange(10, 26))           # off 10-25 minutes

    sensors_dir = feeds_root / store_id / "sensors"
    readings_written = 0
    for asset_id in coolers:
        is_faulted = asset_id == faulted
        fault = (fault_start, fault_repair) if is_faulted and door is None and stuck is None else None
        readings, excursions, states, stuck_window = build_cooler_series(
            seed, day, store_id, asset_id, fault,
            door=door if is_faulted else None, blip=None if is_faulted else blip, stuck=stuck if is_faulted else None)
        write_cooler_csv(sensors_dir, store_id, asset_id, readings, states)
        readings_written += len(readings) + len(states)
        benign.extend(excursions)

        if not is_faulted:
            continue
        if stuck_window:
            # A stuck defrost is a fault from the minute it should have ended (ADR 015).
            fault_start, fault_repair = stuck_window[1], stuck_window[2]
        # detectable_at comes from the data we just wrote: the first reading at or above
        # the limit after the fault began. Never modelled, so the label cannot drift.
        started = midnight + timedelta(minutes=fault_start)
        window = [(datetime.strptime(r["timestamp"], "%Y-%m-%dT%H:%M:%SZ"), float(r["value"])) for r in readings]
        window = [(ts, v) for ts, v in window if started <= ts < midnight + timedelta(minutes=fault_repair + 120)]
        breach = next((ts for ts, v in window if v >= COLD_HOLDING_LIMIT_C), None)
        if breach is None:
            raise AssertionError(
                f"{asset_id}: injected fault never crossed {COLD_HOLDING_LIMIT_C} C, so it "
                "has no detectable_at and cannot be scored. Check the thermal constants."
            )
        incidents.append(Incident(
            incident_id=f"{day.isoformat()}-{store_id}-{asset_id}-warm",
            store_id=store_id,
            kind=KIND_COOLER_WARM,
            severity=SEVERITY_CRITICAL,
            asset_id=asset_id,
            started_at=started,
            detectable_at=breach,
            ended_at=midnight + timedelta(minutes=fault_repair),
            ground_truth={
                "limit_c": COLD_HOLDING_LIMIT_C,
                "peak_c": round(max(v for _, v in window), 2),  # this fault's peak, not a defrost's
                "minutes_above_limit": _minutes_at_risk(readings, started),
                "cause": cause,
                **({"defrost_started_at": (midnight + timedelta(minutes=stuck_window[0])).isoformat()} if stuck_window else {}),
            },
        ))

    # --- missing export ---------------------------------------------------------------
    slots = export_slots(day)
    skipped = [plan.choice(slots[2:-2])]  # not the first or last file of the day
    quiet = None
    if variant:
        if variant.choice(["one", "two_in_a_row"]) == "two_in_a_row":
            i = slots.index(skipped[0])
            skipped.append(slots[i + 1])  # slots[2:-2] leaves room for the next one
        # A half hour with no sales: the export comes, header only (a cashier off sick, say).
        quiet = variant.choice([s for s in slots[1:-1] if s not in skipped])
        quiet_exports.append({"store_id": store_id, "slot": quiet.isoformat(), "cause": "no_sales"})
    baskets = build_baskets(seed, day, store_id, load_profile(BASKET_PROFILE))
    files, rows = write_pos_exports(
        feeds_root / store_id / "pos", day, store_id, baskets, skip_slots=set(skipped), quiet_slot=quiet
    )
    for slot in skipped:
        incidents.append(Incident(
            incident_id=f"{day.isoformat()}-{store_id}-pos-missing-{slot.strftime('%H%M')}",
            store_id=store_id,
            kind=KIND_MISSING_EXPORT,
            severity=SEVERITY_WARNING,
            asset_id="pos-export",
            started_at=slot,
            detectable_at=slot + timedelta(minutes=EXPORT_GRACE_MINUTES),
            ended_at=None,  # a file that never arrives is never resolved on the day
            ground_truth={
                "expected_at": slot.isoformat(),
                "grace_minutes": EXPORT_GRACE_MINUTES,
                "cadence_minutes": EXPORT_EVERY_MINUTES,
                "expected_files": len(slots),
                "written_files": files,
                "missing_in_a_row": len(skipped),
            },
        ))

    return {
        "store_id": store_id,
        "pos_files": files,
        "pos_rows": rows,
        "sensor_readings": readings_written,
        "incidents": incidents,
        "benign": benign,
        "quiet_exports": quiet_exports,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate a simulated store-day.")
    parser.add_argument("--seed", type=int, required=True,
                        help="Reproducibility seed. The same seed yields identical output.")
    parser.add_argument("--date", type=Date.fromisoformat, default=Date.today(),
                        help="Day to simulate, YYYY-MM-DD.")
    parser.add_argument("--stores", type=int, default=1, help="Number of stores.")
    parser.add_argument("--first-store", type=int, default=1,
                        help="The first store's number: STORE-<n>. The evaluation gives each seed its own store.")
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "data" / "out",
                        help="Output root. feeds/, systems/ and truth/ are created beneath it.")
    parser.add_argument("--held-out", action="store_true",
                        help="Add the faults and benign cases kept out of tuning (ADR 014): door ajar, "
                             "overnight failure, two exports missing, a power blip, a zero-sales export.")
    parser.add_argument("--stuck-defrost", action="store_true",
                        help="With --held-out: a defrost whose heater stays on is one of the cooler faults "
                             "drawn from (ADR 015). Never used for tuning.")
    args = parser.parse_args(argv)
    if args.stuck_defrost and not args.held_out:
        parser.error("--stuck-defrost adds to the held-out faults: give --held-out too")

    feeds_root = args.out / "feeds" / args.date.isoformat()
    truth_root = args.out / "truth" / args.date.isoformat()
    feeds_root.mkdir(parents=True, exist_ok=True)
    truth_root.mkdir(parents=True, exist_ok=True)

    results = [
        generate_store_day(args.seed, args.date, f"STORE-{n:03d}", feeds_root, held_out=args.held_out,
                           stuck_defrost=args.stuck_defrost)
        for n in range(args.first_store, args.first_store + args.stores)
    ]
    systems_root = args.out / "systems" / args.date.isoformat()
    for r in results:
        shifts = build_shifts(stream(args.seed, f"{r['store_id']}:schedule"), args.date, r["store_id"])
        write_shifts(systems_root / r["store_id"] / "shifts.json", args.date, r["store_id"], shifts)
        r["shifts"] = len(shifts)

    all_incidents = [i for r in results for i in r["incidents"]]
    all_benign = [b for r in results for b in r["benign"]]
    write_truth_file(
        truth_root / "incidents.json",
        generated_for_date=args.date.isoformat(),
        seed=args.seed,
        incidents=all_incidents,
        benign=all_benign,
        benign_exports=[q for r in results for q in r["quiet_exports"]],
    )

    # Beside the answer key, never in feeds/: a real store sends only POS exports and sensor
    # readings, and this file describes how the faults are built.
    (truth_root / "manifest.json").write_text(json.dumps({
        "data": "simulated",
        "warning": "Synthetic data produced by sim/run.py. Not real store data.",
        "date": args.date.isoformat(),
        "seed": args.seed,
        "held_out": args.held_out,
        "stuck_defrost": args.stuck_defrost,
        "stores": [r["store_id"] for r in results],
        "pos_files": sum(r["pos_files"] for r in results),
        "pos_rows": sum(r["pos_rows"] for r in results),
        "sensor_readings": sum(r["sensor_readings"] for r in results),
        "shifts": sum(r["shifts"] for r in results),
        "fitted_from": [
            f"sim/profiles/{BASKET_PROFILE}",
            "sim/profiles/online_retail_ii.profile.json",
        ],
        "assumptions": [
            f"Opening hours {OPEN_HOUR:02d}:00-{CLOSE_HOUR:02d}:00 and a "
            f"{EXPORT_EVERY_MINUTES}-minute export cadence: not measured.",
            f"{CUSTOMERS_PER_DAY} customers per store-day: not measured.",
            "Basket composition and checkout hours come from a panel of frequent "
            "shoppers at one US grocery retailer; weekday and weekend are inferred "
            "from its weekly cycle, as it has no calendar dates.",
            "Unit prices fitted to UCI's measured quantiles, which are UK giftware "
            "prices standing in for grocery prices.",
            "Cooler thermal model (baseline, cycling, fault ramp) is MODELLED, not fitted: "
            "no public supermarket cooler telemetry was found. Defrost length and rise are "
            "from manufacturers' documents (ADR 014). The defrost state rows are the "
            "controller's, as a monitoring system would log them (ADR 015).",
            "Held-out faults (door ajar, overnight failure, power blip, zero-sales export, "
            "stuck defrost): MODELLED, no source.",
            "Staff rota, headcount and call-outs (sim/schedule.py): not measured.",
        ],
    }, indent=2) + "\n")

    print(f"seed={args.seed} date={args.date.isoformat()}")
    for r in results:
        print(f"  {r['store_id']}: {r['pos_files']} POS files, {r['pos_rows']} rows, "
              f"{r['sensor_readings']} sensor readings, {r['shifts']} shifts")
    print(f"  incidents: {len(all_incidents)}  benign excursions: {len(all_benign)}")
    print(f"  feeds: {feeds_root}")
    print(f"  systems: {systems_root}")
    print(f"  truth: {truth_root / 'incidents.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
