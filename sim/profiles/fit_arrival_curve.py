"""Fit a within-day shopper-arrival curve from City of Melbourne pedestrian counts.

Why this source: the UCI Online Retail II dataset has true minute-resolution
timestamps but is an online B2B gift wholesaler, so its own hour-of-day shape is a
single midday office peak (measured: see online_retail_ii.profile.json). Reusing it
would make our simulated store behave like an office. Melbourne's pedestrian
counting system measures people actually walking past shops, which is the signal we
want. The Instacart 2017 dataset would have been the obvious alternative but has
been withdrawn (its page returns 404 and its S3 object 403), so it cannot be cited.

Sensor choice matters and is a judgement call, so this script makes it explicit and
checks it: Bourke Street Mall is a pedestrian-only shopping mall and Melbourne
Central is a shopping centre, whereas Flinders Street Station's barriers measure
commuters. We fit on the retail sensors and keep the station as a contrast to show
the difference is real rather than assumed.

Source:  City of Melbourne Open Data, "Pedestrian Counting System (counts per hour)"
         https://data.melbourne.vic.gov.au/explore/dataset/
         pedestrian-counting-system-monthly-counts-per-hour/
Licence: CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/legalcode)
Usage:   .venv/bin/python -I sim/profiles/fit_arrival_curve.py <csv> [out.json]
"""

import json
import sys
from pathlib import Path

import pandas as pd

# Verified against the sensor-locations dataset, not inferred from the codes.
RETAIL_SENSORS = {
    "Bou292_T": "Bourke Street Mall (North)",
    "Bou283_T": "Bourke Street Mall (South)",
    "Swa295_T": "Melbourne Central",
}
CONTRAST_SENSORS = {"FliS_T": "Flinders Underpass - Myki Barriers (train station)"}


def hour_weights(df: pd.DataFrame) -> list[float]:
    """Normalised 24-bin share of daily footfall. Sums to 1.0."""
    totals = df.groupby("hourday")["pedestriancount"].sum()
    totals = totals.reindex(range(24), fill_value=0)
    s = totals.sum()
    return [round(float(v) / float(s), 6) for v in totals] if s else [0.0] * 24


def bar(w: list[float]) -> str:
    peak = max(w) or 1.0
    return "".join(" ▁▂▃▄▅▆▇█"[min(8, int(8 * v / peak))] for v in w)


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 2

    csv = Path(sys.argv[1])
    df = pd.read_csv(csv, sep=";", encoding="utf-8-sig")
    df["sensing_date"] = pd.to_datetime(df["sensing_date"], errors="coerce")
    df = df.dropna(subset=["sensing_date", "hourday", "pedestriancount"])
    df["dow"] = df["sensing_date"].dt.day_of_week  # 0=Mon .. 6=Sun

    retail = df[df["sensor_name"].isin(RETAIL_SENSORS)]
    contrast = df[df["sensor_name"].isin(CONTRAST_SENSORS)]

    weekday = hour_weights(retail[retail["dow"] < 5])
    weekend = hour_weights(retail[retail["dow"] >= 5])
    station = hour_weights(contrast[contrast["dow"] < 5])

    print(f"{'='*72}\nARRIVAL CURVE (share of a day's footfall, per hour)\n{'='*72}")
    print(f"rows: {len(df):,}   "
          f"dates: {df['sensing_date'].min().date()} -> {df['sensing_date'].max().date()}")
    print(f"\n{'hour':>5} {'retail wkday':>13} {'retail wkend':>13} {'station wkday':>14}")
    for h in range(24):
        print(f"{h:02d}:00 {weekday[h]*100:12.2f}% {weekend[h]*100:12.2f}% "
              f"{station[h]*100:13.2f}%")

    print("\nshape at a glance (00:00 -> 23:00):")
    print(f"  retail, weekday  {bar(weekday)}")
    print(f"  retail, weekend  {bar(weekend)}")
    print(f"  station, weekday {bar(station)}   <- commuter, NOT what we want")

    pk = sorted(range(24), key=lambda h: -weekday[h])[:3]
    pks = sorted(range(24), key=lambda h: -station[h])[:3]
    print(f"\n  retail weekday busiest hours : {[f'{h:02d}:00' for h in pk]}")
    print(f"  station weekday busiest hours: {[f'{h:02d}:00' for h in pks]}")

    report = {
        "source": {
            "name": "City of Melbourne Open Data - Pedestrian Counting System "
                    "(counts per hour)",
            "url": "https://data.melbourne.vic.gov.au/explore/dataset/"
                   "pedestrian-counting-system-monthly-counts-per-hour/",
            "licence": "CC BY 4.0",
            "licence_url": "https://creativecommons.org/licenses/by/4.0/legalcode",
            "attribution": "Contains data from City of Melbourne Open Data, "
                           "licensed under CC BY 4.0.",
            "rows_used": int(len(df)),
            "date_range": [str(df["sensing_date"].min().date()),
                           str(df["sensing_date"].max().date())],
        },
        "method": {
            "fitted_on": RETAIL_SENSORS,
            "contrast_only_not_fitted": CONTRAST_SENSORS,
            "note": "Weights are each hour's share of a day's total footfall, "
                    "normalised to sum to 1.0. Used as relative arrival intensity "
                    "for the simulated store, not as an absolute customer count.",
            "known_limitations": [
                "Street footfall is a proxy for shop entries, not a door count.",
                "Melbourne, Australia: southern-hemisphere seasons and local "
                "trading hours.",
                "Sensor selection is a judgement call; the station contrast is "
                "reported so the effect of that choice is visible.",
            ],
        },
        "hour_weights": {
            "retail_weekday": weekday,
            "retail_weekend": weekend,
            "station_weekday_contrast_do_not_use": station,
        },
    }

    if len(sys.argv) > 2:
        Path(sys.argv[2]).write_text(json.dumps(report, indent=2))
        print(f"\nprofile written -> {sys.argv[2]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
