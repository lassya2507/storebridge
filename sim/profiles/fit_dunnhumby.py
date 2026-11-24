"""Fit basket composition and checkout hours from dunnhumby "The Complete Journey".

What this measures, and why from here: receipt-level grocery transactions with a real
time of day. It is the only source we have for how many lines a grocery basket has,
how many units each line has, and when people actually check out.

Only aggregate counts are written. The raw files stay in git-ignored data/raw/: the
Source Files terms allow research, personal or non-commercial use and do not allow the
data itself to be redistributed or modified.

Source:  dunnhumby Source Files, https://www.dunnhumby.com/source-files/
Terms:   https://www.dunnhumby.com/terms-and-conditions/
Usage:   .venv/bin/python -I sim/profiles/fit_dunnhumby.py <raw dir> [out.json]
"""

import hashlib
import json
import sys
from pathlib import Path

import pandas as pd

# Not grocery purchases. Fuel quantities are pump units (up to 89,638 on one line) and
# miscellaneous sales transactions are till adjustments; a blank department has no product.
NON_MERCHANDISE = {"KIOSK-GAS": "fuel forecourt", "MISC SALES TRAN": "till adjustments",
                   " ": "no department recorded"}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def pct(n: int, total: int) -> float:
    return round(100.0 * n / total, 3)


def hour_shares(baskets: pd.DataFrame) -> list[float]:
    s = (baskets.TRANS_TIME // 100).value_counts(normalize=True)
    return [round(float(s.get(h, 0.0)), 6) for h in range(24)]


def weekend_residues(by_residue: list[int]) -> list[int]:
    """The two adjacent DAY % 7 values with the most baskets.

    The data has day numbers, not dates, so weekday is unknown. A weekend shows up as two
    neighbouring days that are busier than the other five. This is an inference, and the
    profile records the counts it rests on.
    """
    pairs = [(i, (i + 1) % 7) for i in range(7)]
    return list(max(pairs, key=lambda p: by_residue[p[0]] + by_residue[p[1]]))


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 2
    raw = Path(sys.argv[1])
    out = Path(sys.argv[2]) if len(sys.argv) > 2 else Path(__file__).with_name(
        "dunnhumby_complete_journey.profile.json")

    tx_path, product_path = raw / "transaction_data.csv", raw / "product.csv"
    tx = pd.read_csv(tx_path)
    products = pd.read_csv(product_path, usecols=["PRODUCT_ID", "DEPARTMENT"])
    rows = tx.merge(products, on="PRODUCT_ID", how="left")
    total = len(rows)

    merchandise = ~rows.DEPARTMENT.isin(NON_MERCHANDISE)
    positive = rows.QUANTITY > 0
    grocery = rows[merchandise & positive]
    baskets = grocery.drop_duplicates("BASKET_ID")

    lines = grocery.groupby("BASKET_ID").size()
    quantity = grocery.QUANTITY.value_counts().sort_index()

    by_residue = baskets.DAY.mod(7).value_counts().reindex(range(7), fill_value=0)
    by_residue = [int(n) for n in by_residue]
    weekend = weekend_residues(by_residue)
    is_weekend = baskets.DAY.mod(7).isin(weekend)

    profile = {
        "source": {
            "name": "dunnhumby - The Complete Journey",
            "url": "https://www.dunnhumby.com/source-files/",
            "terms": "dunnhumby Source Files terms of use "
                     "(https://www.dunnhumby.com/terms-and-conditions/): research, personal "
                     "or non-commercial use; the data itself is not redistributed. Only the "
                     "aggregate counts below are committed.",
            "attribution": "Derived from dunnhumby, The Complete Journey (Source Files).",
            "what_it_is": "dunnhumby: 'a representation of household level transactions "
                          "over two years from a group of 2,500 households who are frequent "
                          "shoppers at a retailer'; each row is 'essentially the same line "
                          "that would be found on a store receipt'.",
            "sha256": {tx_path.name: sha256(tx_path), product_path.name: sha256(product_path)},
            "rows": total,
            "baskets": int(tx.BASKET_ID.nunique()),
            "households": int(tx.household_key.nunique()),
            "stores": int(tx.STORE_ID.nunique()),
        },
        "method": {
            "excluded_departments": NON_MERCHANDISE,
            "excluded_quantity": "QUANTITY <= 0 rows are counted under data_quality and "
                                 "left out of the distributions.",
            "grocery_rows": len(grocery),
            "grocery_baskets": len(lines),
            "weekend_inference": {
                "baskets_by_day_mod_7": by_residue,
                "weekend_residues": weekend,
                "note": "No calendar dates in the data. The two adjacent busiest day "
                        "residues are taken as the weekend. Inferred, not given.",
            },
            "known_limitations": [
                "A panel of 2,500 frequent shoppers, not every customer of a store.",
                "A US grocery retailer; 582 stores pooled, so no per-store volume.",
                "Weekday and weekend are inferred from the weekly cycle.",
            ],
        },
        "basket_lines": {
            "counts": {str(int(k)): int(v) for k, v in lines.value_counts().sort_index().items()},
            "median": float(lines.median()),
            "p90": float(lines.quantile(0.9)),
            "share_single_line": round(float((lines == 1).mean()), 6),
        },
        "quantity_per_line": {
            "counts": {str(int(k)): int(v) for k, v in quantity.items()},
            "share_single_unit": round(float(quantity.get(1, 0) / quantity.sum()), 6),
        },
        "hour_weights": {
            "weekday": hour_shares(baskets[~is_weekend]),
            "weekend": hour_shares(baskets[is_weekend]),
        },
        "data_quality": {
            "zero_quantity": {"rows": int((rows.QUANTITY == 0).sum()),
                              "percent_of_total": pct(int((rows.QUANTITY == 0).sum()), total)},
            "non_positive_sales_value": {
                "rows": int((rows.SALES_VALUE <= 0).sum()),
                "percent_of_total": pct(int((rows.SALES_VALUE <= 0).sum()), total)},
            "fuel_quantity_over_100": {
                "rows": int(((rows.DEPARTMENT == "KIOSK-GAS") & (rows.QUANTITY > 100)).sum()),
                "note": "Valid sales, not defects: a quantity cap would quarantine fuel."},
        },
    }
    out.write_text(json.dumps(profile, indent=2) + "\n")
    print(f"wrote {out}: {len(lines):,} grocery baskets, median {lines.median():.0f} lines, "
          f"weekend residues {weekend}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
