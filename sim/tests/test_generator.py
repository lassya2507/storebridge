"""Tests for the store-day generator.

Two things these tests exist to protect:

1. **Reproducibility.** If the same seed stops producing the same bytes, every number we
   have recorded from the simulator becomes unverifiable.
2. **Label integrity.** The incident file is the answer key for the alert evaluation. If a
   label disagrees with the data it describes, the evaluation measures nothing.
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
from collections import Counter
from fnmatch import fnmatch
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from sim.incidents import COLD_HOLDING_LIMIT_C, KIND_COOLER_WARM, KIND_MISSING_EXPORT
from sim.run import BASKET_PROFILE, DEFECTS, POS_COLUMNS, hour_weights, load_profile, main

DAY = date(2026, 11, 23)


def generate(out: Path, seed: int, day: date = DAY) -> None:
    assert main(["--seed", str(seed), "--date", day.isoformat(), "--out", str(out)]) == 0


def tree_hashes(root: Path) -> dict[str, str]:
    return {
        str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


@pytest.fixture(scope="module")
def run_dir(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("seed1")
    generate(out, seed=1)
    return out


@pytest.fixture(scope="module")
def truth(run_dir: Path) -> dict:
    return json.loads((run_dir / "truth" / DAY.isoformat() / "incidents.json").read_text())


def read_pos(feeds: Path) -> list[dict]:
    rows: list[dict] = []
    for path in sorted(feeds.glob("*/pos/*.csv")):
        with path.open(newline="", encoding="utf-8") as fh:
            rows.extend(csv.DictReader(fh))
    return rows


@pytest.fixture(scope="module")
def pos_rows(run_dir: Path) -> list[dict]:
    return read_pos(run_dir / "feeds" / DAY.isoformat())


@pytest.fixture(scope="module")
def chain_rows(tmp_path_factory) -> list[dict]:
    """Ten store-days (~90k rows), for every test that checks a rate.

    One store-day is too small: cancellations arrive a whole basket at a time, ~16 baskets
    a day, so a single large basket swings the rate. On one store-day the negative-quantity
    test could not tell the double-counting bug from noise. SIM_TEST_SEED reruns these
    checks on another seed.
    """
    out = tmp_path_factory.mktemp("chain")
    seed = os.environ.get("SIM_TEST_SEED", "1")
    assert main(["--seed", seed, "--date", DAY.isoformat(), "--stores", "10",
                 "--out", str(out)]) == 0
    return read_pos(out / "feeds" / DAY.isoformat())


# --- reproducibility ------------------------------------------------------------------

def test_same_seed_produces_identical_bytes(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    generate(a, seed=7)
    generate(b, seed=7)
    assert tree_hashes(a) == tree_hashes(b)


def test_different_seeds_produce_different_output(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    generate(a, seed=7)
    generate(b, seed=8)
    # If these matched, --seed would be decorative and held-out seeds meaningless.
    assert tree_hashes(a) != tree_hashes(b)


# --- the answer key is reachable only by the evaluation --------------------------------

# What a real store sends: <store>/<kind>/<file>, and nothing else.
REAL_STORE_FILES = {
    "pos": ("pos_*.csv", ",".join(POS_COLUMNS)),
    "sensors": ("cooler_*.csv", "timestamp,store_id,asset_id,metric,value"),
}


def test_feeds_hold_only_what_a_real_store_sends(run_dir: Path):
    """An allowlist, not a blocklist. The agent reads feeds/, so every file there must be a
    POS export or a sensor file with the real header. The old version of this test only
    looked for a file named incidents.json, which would miss labels leaked under any other
    name, and a simulator manifest did sit here unnoticed until 2026-11-23.
    """
    feeds = run_dir / "feeds" / DAY.isoformat()
    files = [p for p in feeds.rglob("*") if p.is_file()]
    assert files
    for path in files:
        rel = path.relative_to(feeds)
        assert len(rel.parts) == 3, f"unexpected location: {rel}"
        _store, kind, name = rel.parts
        assert kind in REAL_STORE_FILES, f"unexpected folder: {rel}"
        pattern, header = REAL_STORE_FILES[kind]
        assert fnmatch(name, pattern), f"unexpected file: {rel}"
        assert path.read_text(encoding="utf-8").splitlines()[0] == header, rel


def test_answer_key_and_run_metadata_live_outside_the_feeds(run_dir: Path):
    truth = run_dir / "truth" / DAY.isoformat()
    for name in ("incidents.json", "manifest.json"):
        assert (truth / name).is_file(), name
        assert not (truth / name).is_relative_to(run_dir / "feeds")


def test_run_is_labelled_simulated(run_dir: Path):
    manifest = json.loads((run_dir / "truth" / DAY.isoformat() / "manifest.json").read_text())
    assert manifest["data"] == "simulated"
    assert manifest["assumptions"], "unmeasured parameters must be disclosed"


# --- label integrity ------------------------------------------------------------------

def test_both_incident_kinds_are_injected(truth: dict):
    kinds = {i["kind"] for i in truth["incidents"]}
    assert kinds == {KIND_COOLER_WARM, KIND_MISSING_EXPORT}


def test_incident_ids_are_unique(truth: dict):
    ids = [i["incident_id"] for i in truth["incidents"]]
    assert len(ids) == len(set(ids))


def test_detection_never_precedes_the_fault(truth: dict):
    for i in truth["incidents"]:
        started = datetime.fromisoformat(i["started_at"])
        detectable = datetime.fromisoformat(i["detectable_at"])
        assert detectable >= started, i["incident_id"]


def check_cooler_labels(run_dir: Path, truth: dict) -> None:
    """The label must be the first breach in the file, not a modelled guess.

    This is the check that stops the answer key drifting away from the readings. If
    detectable_at were computed from the thermal model instead of the emitted data, a
    change to the sensor noise would silently invalidate every time-to-detect figure.
    """
    coolers = [i for i in truth["incidents"] if i["kind"] == KIND_COOLER_WARM]
    assert coolers
    for incident in coolers:
        store = incident["store_id"]
        path = run_dir / "feeds" / DAY.isoformat() / store / "sensors" / f"cooler_{store}_{incident['asset_id']}.csv"
        with path.open(newline="", encoding="utf-8") as fh:
            readings = [
                (datetime.strptime(r["timestamp"], "%Y-%m-%dT%H:%M:%SZ"), float(r["value"]))
                for r in csv.DictReader(fh) if r["metric"] == "air_temperature_c"
            ]

        started = datetime.fromisoformat(incident["started_at"])
        detectable = datetime.fromisoformat(incident["detectable_at"])
        after_fault = [(ts, v) for ts, v in readings if ts >= started]

        first_breach = next(ts for ts, v in after_fault if v >= COLD_HOLDING_LIMIT_C)
        assert first_breach == detectable, incident["incident_id"]
        # And nothing between the fault starting and that moment was already breaching.
        assert all(v < COLD_HOLDING_LIMIT_C for ts, v in after_fault if ts < detectable)
        # Its own peak, read in its own window: never a defrost's earlier in the day.
        ended = datetime.fromisoformat(incident["ended_at"])
        own = [v for ts, v in after_fault if ts < ended + timedelta(minutes=120)]
        assert incident["ground_truth"]["peak_c"] == max(own) >= COLD_HOLDING_LIMIT_C, incident["incident_id"]


def check_missing_exports(run_dir: Path, truth: dict) -> None:
    missing = [i for i in truth["incidents"] if i["kind"] == KIND_MISSING_EXPORT]
    assert missing
    for incident in missing:
        gt = incident["ground_truth"]
        pos = run_dir / "feeds" / DAY.isoformat() / incident["store_id"] / "pos"
        written = sorted(p.name for p in pos.glob("*.csv"))
        assert len(written) == gt["written_files"] == gt["expected_files"] - gt["missing_in_a_row"]
        expected_at = datetime.fromisoformat(gt["expected_at"])
        assert not any(expected_at.strftime("%Y%m%d_%H%M") in name for name in written)


def test_cooler_detectable_at_matches_the_recorded_data(run_dir: Path, truth: dict):
    check_cooler_labels(run_dir, truth)


def test_missing_export_really_is_missing(run_dir: Path, truth: dict):
    check_missing_exports(run_dir, truth)


def test_defrosts_last_as_long_as_the_manufacturers_say(truth: dict):
    """20-40 minutes (ADR 014): a rule tuned on short defrosts would alarm at every real one."""
    defrosts = [b for b in truth["benign_excursions"] if b["cause"] == "scheduled_defrost"]
    assert defrosts
    for b in defrosts:
        minutes = (datetime.fromisoformat(b["ended_at"]) - datetime.fromisoformat(b["started_at"])).total_seconds() / 60
        assert 20 <= minutes <= 40, b


# --- held-out faults (ADR 014). Seed 101 is in neither the tuning nor the held-out set. ---

HELD_OUT_TEST_SEED = 101


@pytest.fixture(scope="module")
def held_out_dir(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("held_out")
    assert main(["--seed", str(HELD_OUT_TEST_SEED), "--date", DAY.isoformat(), "--stores", "9",
                 "--held-out", "--out", str(out)]) == 0
    return out


@pytest.fixture(scope="module")
def held_out_truth(held_out_dir: Path) -> dict:
    return json.loads((held_out_dir / "truth" / DAY.isoformat() / "incidents.json").read_text())


def test_held_out_labels_match_their_data(held_out_dir: Path, held_out_truth: dict):
    check_cooler_labels(held_out_dir, held_out_truth)
    check_missing_exports(held_out_dir, held_out_truth)


def test_each_held_out_day_has_one_cooler_fault_and_one_or_two_missing_exports_in_a_row(held_out_truth: dict):
    by_store: dict[str, list[dict]] = {}
    for i in held_out_truth["incidents"]:
        by_store.setdefault(i["store_id"], []).append(i)
    assert len(by_store) == 9
    causes = set()
    for store, incidents in by_store.items():
        coolers = [i for i in incidents if i["kind"] == KIND_COOLER_WARM]
        missing = sorted(datetime.fromisoformat(i["started_at"]) for i in incidents if i["kind"] == KIND_MISSING_EXPORT)
        assert len(coolers) == 1, store
        causes.add(coolers[0]["ground_truth"]["cause"])
        assert len(missing) in (1, 2), store
        if len(missing) == 2:
            assert (missing[1] - missing[0]).total_seconds() == 30 * 60, store  # in a row
    assert causes == {"compressor_failure", "door_ajar", "compressor_failure_overnight"}


def test_a_zero_sales_export_comes_with_its_header_only_and_is_not_an_incident(held_out_dir: Path, held_out_truth: dict):
    quiet = held_out_truth["benign_exports"]
    assert len(quiet) == 9  # one a day
    labelled = {(i["store_id"], i["started_at"]) for i in held_out_truth["incidents"]}
    for q in quiet:
        slot = datetime.fromisoformat(q["slot"])
        path = held_out_dir / "feeds" / DAY.isoformat() / q["store_id"] / "pos" / f"pos_{q['store_id']}_{slot.strftime('%Y%m%d_%H%M')}.csv"
        assert path.read_text(encoding="utf-8").splitlines() == [",".join(POS_COLUMNS)], q
        assert (q["store_id"], q["slot"]) not in labelled


def test_the_held_out_flag_leaves_the_base_plan_alone(tmp_path: Path, held_out_truth: dict):
    """Its draws come from a stream of their own: the faulted cooler and first missing slot stay put."""
    assert main(["--seed", str(HELD_OUT_TEST_SEED), "--date", DAY.isoformat(), "--stores", "9", "--out", str(tmp_path)]) == 0
    base = json.loads((tmp_path / "truth" / DAY.isoformat() / "incidents.json").read_text())

    def plan(truth: dict) -> dict[str, tuple[str, str]]:
        out = {}
        for store in {i["store_id"] for i in truth["incidents"]}:
            cooler = next(i for i in truth["incidents"] if i["store_id"] == store and i["kind"] == KIND_COOLER_WARM)
            first = min(i["started_at"] for i in truth["incidents"] if i["store_id"] == store and i["kind"] == KIND_MISSING_EXPORT)
            out[store] = (cooler["asset_id"], first)
        return out

    assert plan(held_out_truth) == plan(base)
    assert base["benign_exports"] == []


def test_a_power_blip_is_disclosed_never_labelled(held_out_truth: dict):
    blips = [b for b in held_out_truth["benign_excursions"] if b["cause"] == "power_blip"]
    faulted = {(i["store_id"], i["asset_id"]) for i in held_out_truth["incidents"] if i["kind"] == KIND_COOLER_WARM}
    assert blips, "no blip crossed the limit: precision against blips would go untested"
    assert all((b["store_id"], b["asset_id"]) not in faulted for b in blips)


def read_states(path: Path) -> list[tuple[datetime, str]]:
    with path.open(newline="", encoding="utf-8") as fh:
        return [(datetime.strptime(r["timestamp"], "%Y-%m-%dT%H:%M:%SZ"), r["value"])
                for r in csv.DictReader(fh) if r["metric"] == "defrost_active"]


def test_the_controllers_defrost_state_is_in_the_feed(run_dir: Path, truth: dict):
    """ADR 015: its state at midnight, then each change; each defrost 20-40 minutes, every disclosed one inside one."""
    defrosts = []
    for path in sorted(run_dir.glob(f"feeds/{DAY.isoformat()}/*/sensors/cooler_*.csv")):
        states = read_states(path)
        assert states[0][0] == datetime.combine(DAY, datetime.min.time()), path.name
        assert all(a[1] != b[1] for a, b in zip(states, states[1:])), "only changes are written"
        ons = [(ts, path.name) for ts, v in states if v == "1"]
        for (start, value), (end, _) in zip(states, states[1:]):
            if value == "1" and start > states[0][0]:
                assert 20 <= (end - start).total_seconds() / 60 <= 40, path.name
                defrosts.append((path.name, start, end))
        assert len(ons) >= 3, path.name  # four a day, one perhaps running over midnight
    for b in truth["benign_excursions"]:
        name = f"cooler_{b['store_id']}_{b['asset_id']}.csv"
        start, end = datetime.fromisoformat(b["started_at"]), datetime.fromisoformat(b["ended_at"])
        assert any(n == name and s <= start and end <= e for n, s, e in defrosts), b


# --- the stuck defrost (ADR 015): held out, never used for tuning ---

@pytest.fixture(scope="module")
def stuck_dir(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("stuck")
    assert main(["--seed", str(HELD_OUT_TEST_SEED), "--date", DAY.isoformat(), "--stores", "12",
                 "--held-out", "--stuck-defrost", "--out", str(out)]) == 0
    return out


@pytest.fixture(scope="module")
def stuck_truth(stuck_dir: Path) -> dict:
    return json.loads((stuck_dir / "truth" / DAY.isoformat() / "incidents.json").read_text())


def test_stuck_defrost_days_keep_honest_labels(stuck_dir: Path, stuck_truth: dict):
    check_cooler_labels(stuck_dir, stuck_truth)
    check_missing_exports(stuck_dir, stuck_truth)
    check_benign(stuck_truth)
    causes = {i["ground_truth"]["cause"] for i in stuck_truth["incidents"] if i["kind"] == KIND_COOLER_WARM}
    assert causes == {"compressor_failure", "door_ajar", "compressor_failure_overnight", "stuck_defrost"}


def test_a_stuck_defrost_is_reported_until_fixed_and_labelled_from_when_it_should_have_ended(stuck_dir: Path, stuck_truth: dict):
    stuck = [i for i in stuck_truth["incidents"] if i["ground_truth"].get("cause") == "stuck_defrost"]
    assert stuck
    for i in stuck:
        began = datetime.fromisoformat(i["ground_truth"]["defrost_started_at"])
        should_have_ended, fixed = datetime.fromisoformat(i["started_at"]), datetime.fromisoformat(i["ended_at"])
        assert 20 <= (should_have_ended - began).total_seconds() / 60 <= 40, i["incident_id"]  # a normal defrost's length
        assert 60 <= (fixed - should_have_ended).total_seconds() / 60 <= 180, i["incident_id"]
        states = read_states(stuck_dir / "feeds" / DAY.isoformat() / i["store_id"] / "sensors" / f"cooler_{i['store_id']}_{i['asset_id']}.csv")
        after = [s for s in states if s[0] >= began]
        assert after[:2] == [(began, "1"), (fixed, "0")], i["incident_id"]  # the controller says defrost until the fix


def test_the_stuck_defrost_needs_the_held_out_flag(tmp_path: Path):
    with pytest.raises(SystemExit):
        main(["--seed", "1", "--date", DAY.isoformat(), "--stuck-defrost", "--out", str(tmp_path)])


def test_spent_held_out_seeds_are_the_days_adr_014_scored(tmp_path: Path):
    """Seeds 6-25 are tuning data now (ADR 015): without --stuck-defrost they must be the same days.
    ADR 014's one false alarm, STORE-021 COOLER-01, was a power blip from 04:07 into the 04:21 defrost."""
    assert main(["--seed", "21", "--date", DAY.isoformat(), "--first-store", "21", "--held-out", "--out", str(tmp_path)]) == 0
    benign = json.loads((tmp_path / "truth" / DAY.isoformat() / "incidents.json").read_text())["benign_excursions"]
    starts = {(b["asset_id"], b["cause"], datetime.fromisoformat(b["started_at"]).strftime("%H:%M")) for b in benign}
    assert {("COOLER-01", "power_blip", "04:07"), ("COOLER-01", "scheduled_defrost", "04:21")} <= starts


def test_benign_excursions_are_disclosed_and_unlabelled(truth: dict):
    check_benign(truth)


def test_held_out_benign_excursions_are_disclosed_and_unlabelled(held_out_truth: dict):
    check_benign(held_out_truth)


def check_benign(truth: dict) -> None:
    """Defrost breaches exist, are above the limit, and are deliberately not incidents.

    Their presence is what makes precision a real measurement: a rule that alerts on a
    single warm reading is charged a false positive for each of these.
    """
    benign = truth["benign_excursions"]
    assert benign, "without benign breaches, precision is trivially perfect"
    assert all(b["peak_c"] >= COLD_HOLDING_LIMIT_C for b in benign)

    labelled = [
        (datetime.fromisoformat(i["started_at"]),
         datetime.fromisoformat(i["ended_at"]) + timedelta(minutes=120) if i["ended_at"] else datetime.max,
         i["asset_id"], i["store_id"])
        for i in truth["incidents"] if i["kind"] == KIND_COOLER_WARM
    ]
    for b in benign:
        start, end = datetime.fromisoformat(b["started_at"]), datetime.fromisoformat(b["ended_at"])
        for i_start, i_end, asset, store in labelled:
            if (store, asset) == (b["store_id"], b["asset_id"]):
                overlaps = start < i_end and i_start < end
                assert not overlaps, f"benign window overlaps incident {asset}"


# --- the feeds look like a real export ------------------------------------------------

def test_pos_columns_match_the_real_export_shape(run_dir: Path):
    pos = run_dir / "feeds" / DAY.isoformat() / "STORE-001" / "pos"
    for path in sorted(pos.glob("*.csv")):
        with path.open(newline="", encoding="utf-8") as fh:
            assert next(csv.reader(fh)) == POS_COLUMNS, path.name


def test_timestamps_are_minute_resolution(pos_rows: list[dict]):
    # The measured profile found exactly one distinct seconds value across 1,067,371 real
    # rows: tills record to the minute. Our export should not invent sub-minute precision.
    assert {r["InvoiceDate"][-2:] for r in pos_rows} == {"00"}


def test_busiest_hour_follows_the_measured_checkout_curve(chain_rows: list[dict]):
    # Count baskets, not rows: rows add basket-size noise to an arrival-time question.
    counts = Counter(int(r["InvoiceDate"][11:13]) for r in
                     {r["Invoice"]: r for r in chain_rows}.values())

    profile = load_profile(BASKET_PROFILE)
    weights = hour_weights(profile, DAY)
    open_hours = [h for h in range(7, 22)]
    expected_peak = max(open_hours, key=lambda h: weights[h])
    observed_peak = max(counts, key=lambda h: counts[h])
    # Sampling noise can move the peak by an hour between adjacent near-equal weights.
    assert abs(observed_peak - expected_peak) <= 1, (observed_peak, expected_peak)


def test_weekends_use_the_weekend_curve():
    profile = load_profile(BASKET_PROFILE)
    weekday, weekend = profile["hour_weights"]["weekday"], profile["hour_weights"]["weekend"]
    assert weekday != weekend  # otherwise this test could not tell them apart
    assert hour_weights(profile, date(2026, 11, 23)) == weekday  # Monday
    assert hour_weights(profile, date(2026, 11, 28)) == weekend  # Saturday
    assert hour_weights(profile, date(2026, 11, 29)) == weekend  # Sunday


# --- basket composition matches what we measured in real receipts --------------------

def baskets(pos_rows: list[dict]) -> dict[str, int]:
    lines: dict[str, int] = {}
    for r in pos_rows:
        lines[r["Invoice"]] = lines.get(r["Invoice"], 0) + 1
    return lines


def test_basket_sizes_follow_the_measured_histogram(chain_rows: list[dict]):
    measured = load_profile(BASKET_PROFILE)["basket_lines"]
    sizes = sorted(baskets(chain_rows).values())
    median = sizes[len(sizes) // 2]
    single = sum(1 for n in sizes if n == 1) / len(sizes)
    # ~8,700 baskets: the single-line share has a standard error of about 0.004, so 0.02
    # is about five. Duplicate rows nudge it down slightly (a 1-line basket gains a copy).
    assert abs(median - measured["median"]) <= 1, (median, measured["median"])
    assert single == pytest.approx(measured["share_single_line"], abs=0.02)


def test_units_per_line_follow_the_measured_histogram(chain_rows: list[dict]):
    measured = load_profile(BASKET_PROFILE)["quantity_per_line"]["share_single_unit"]
    single = sum(1 for r in chain_rows if abs(int(r["Quantity"])) == 1) / len(chain_rows)
    # ~90k lines give a standard error of about 0.0013; 0.01 is over seven of them.
    assert single == pytest.approx(measured, abs=0.01)


# --- defect rates match what we measured in the real export ---------------------------

# Which key in the profile's measured data_quality block each code constant must match.
# The profile is the source of truth here, never DEFECTS: a test that read its target from
# the same constant it is checking would pass no matter what that constant said.
PROFILE_KEYS = {
    "missing_customer_id": "missing_customer_id",
    "negative_quantity": "negative_quantity",
    "cancellation_invoice": "cancellation_invoices (Invoice starts with C)",
    "exact_duplicate_row": "exact_duplicate_rows",
    "non_positive_price": "non_positive_price",
    "blank_description": "blank_or_whitespace_description",
    "non_numeric_stockcode": "non_numeric_stockcode",
}


def measured_rate(name: str) -> float:
    """The rate measured on the real UCI export, read from the committed profile."""
    profile = load_profile("online_retail_ii.profile.json")
    return profile["data_quality"][PROFILE_KEYS[name]]["percent_of_total"] / 100.0


def test_code_defect_rates_equal_the_measured_profile():
    """The generator's constants must be the measured numbers, not hand-typed ones.

    This is the test that gives the rate tests below their teeth. Without it, editing a
    constant in sim/run.py would silently move the target those tests compare against.
    """
    assert set(DEFECTS) == set(PROFILE_KEYS), "a defect was added without a profile key"
    for name, rate in DEFECTS.items():
        assert rate == pytest.approx(measured_rate(name), abs=1e-6), name


@pytest.mark.parametrize(
    "name,predicate",
    [
        ("missing_customer_id", lambda r: r["Customer ID"] == ""),
        ("blank_description", lambda r: r["Description"] == ""),
        ("non_positive_price", lambda r: float(r["Price"]) <= 0),
        ("non_numeric_stockcode", lambda r: not r["StockCode"].isdigit()),
    ],
)
def test_row_defect_rates_track_the_measured_profile(chain_rows, name, predicate):
    """The emitted rows carry the defect rates measured on the real export.

    Within 25% of the measured rate. On ~90k rows the rarest defect here (0.411%) is ~370
    rows, a standard error of about 5%, so 25% is about five standard errors: noise passes,
    a rate that is halved, doubled or wired to the wrong column does not. The target comes
    from the profile, so zeroing a code constant fails here.
    """
    target = measured_rate(name)
    observed = sum(1 for r in chain_rows if predicate(r)) / len(chain_rows)
    assert abs(observed - target) <= 0.25 * target, f"{name}: {observed:.4%} vs {target:.4%}"


def test_cancellation_invoices_are_present_and_fully_negative(chain_rows: list[dict]):
    invoices = {r["Invoice"] for r in chain_rows}
    cancelled = {i for i in invoices if i.startswith("C")}
    rate = len(cancelled) / len(invoices)
    assert 0.005 <= rate <= 0.04, f"cancellation rate {rate:.4%}"
    # A cancellation is a whole invoice reversed, so no line in one may be positive.
    for r in chain_rows:
        if r["Invoice"].startswith("C"):
            assert int(r["Quantity"]) < 0, r["Invoice"]


def test_negative_quantities_are_not_double_counted(chain_rows: list[dict]):
    """Total negatives must match the real export, not cancellations plus a second draw.

    The first version applied the measured 2.150% negative rate on top of cancellation
    invoices, which already force negative quantities: about 3.9% expected. In the real
    export the negatives ARE mostly the cancellations. An earlier version of this test
    allowed up to 1.6x on one store-day and let that bug pass; the band is now 30% on ten
    store-days, which the bug misses by several standard errors.
    """
    target = measured_rate("negative_quantity")
    observed = sum(1 for r in chain_rows if int(r["Quantity"]) < 0) / len(chain_rows)
    assert abs(observed - target) <= 0.3 * target, (
        f"negative quantity {observed:.3%} vs measured {target:.3%}"
    )


def test_exact_duplicate_rows_occur(pos_rows: list[dict]):
    """Duplicates are why item 4 needs idempotency keys, so they must actually be here."""
    seen: set[tuple] = set()
    duplicates = 0
    for r in pos_rows:
        key = tuple(r[c] for c in POS_COLUMNS)
        if key in seen:
            duplicates += 1
        seen.add(key)
    rate = duplicates / len(pos_rows)
    assert 0.003 <= rate <= 0.03, f"duplicate rate {rate:.4%}"
