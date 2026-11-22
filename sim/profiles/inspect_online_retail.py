"""Profile the UCI Online Retail II dataset.

Reads the raw spreadsheet (path given as an argument, never hard-coded) and reports
two things:

1. Structure - columns, types, date range - which tells us what a realistic POS
   export actually looks like.
2. A data-quality catalogue - the real-world defects we will later feed to the
   edge agent's quarantine tests. The point of using real data is that its mess is
   mess we did not imagine.

Nothing here invents a number. Every figure is computed from the file.

Source:  UCI Machine Learning Repository, "Online Retail II" (DOI 10.24432/C5CG6D)
Licence: CC BY 4.0
Usage:   .venv/bin/python -I sim/profiles/inspect_online_retail.py <xlsx> [out.json]
"""

import json
import sys
from pathlib import Path

import pandas as pd


def load(xlsx: Path) -> pd.DataFrame:
    """Load every sheet, caching to CSV because parsing 1M xlsx rows is slow.

    CSV rather than Parquet deliberately: it avoids a pyarrow dependency we would
    otherwise only use for this cache, and the cache stays human-inspectable.
    """
    cache = xlsx.with_suffix(".cache.csv")
    if cache.exists():
        print(f"loading cached {cache.name}")
        return pd.read_csv(cache, low_memory=False)

    print(f"parsing {xlsx.name} (slow, one time only)...")
    sheets = pd.read_excel(xlsx, sheet_name=None, engine="openpyxl")
    frames = []
    for name, df in sheets.items():
        df = df.copy()
        df["SourceSheet"] = name
        frames.append(df)
        print(f"  {name}: {len(df):,} rows")
    out = pd.concat(frames, ignore_index=True)
    out.to_csv(cache, index=False)
    print(f"cached -> {cache.name}")
    return out


def pct(n: int, total: int) -> float:
    return round(100.0 * n / total, 3) if total else 0.0


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 2
    xlsx = Path(sys.argv[1])
    df = load(xlsx)
    total = len(df)

    report: dict = {
        "source": {
            "name": "UCI Online Retail II",
            "doi": "10.24432/C5CG6D",
            "url": "https://archive.ics.uci.edu/dataset/502/online+retail+ii",
            "licence": "CC BY 4.0",
            "file": xlsx.name,
        },
        "structure": {
            "rows": total,
            "columns": {c: str(t) for c, t in df.dtypes.items()},
            "sheets": df["SourceSheet"].value_counts().to_dict(),
        },
    }

    print(f"\n{'='*64}\nSTRUCTURE\n{'='*64}")
    print(f"rows: {total:,}")
    for c, t in df.dtypes.items():
        print(f"  {c:16} {t}")

    # --- timestamps -------------------------------------------------------
    dt = pd.to_datetime(df["InvoiceDate"], errors="coerce")
    report["structure"]["date_range"] = {
        "min": str(dt.min()),
        "max": str(dt.max()),
        "unparseable": int(dt.isna().sum()),
        "distinct_days": int(dt.dt.normalize().nunique()),
        "has_time_of_day": bool((dt.dt.hour.nunique() > 1)),
        "distinct_minutes_seen": int(dt.dt.minute.nunique()),
        "distinct_seconds_seen": int(dt.dt.second.nunique()),
    }
    print(f"\ndate range: {dt.min()}  ->  {dt.max()}")
    print(f"distinct calendar days: {dt.dt.normalize().nunique():,}")
    print(f"minute values seen: {dt.dt.minute.nunique()} / 60   "
          f"second values seen: {dt.dt.second.nunique()} / 60")

    # --- the data-quality catalogue ---------------------------------------
    inv = df["Invoice"].astype(str)
    desc = df["Description"]
    qty = pd.to_numeric(df["Quantity"], errors="coerce")
    price = pd.to_numeric(df["Price"], errors="coerce")
    cust_col = "Customer ID" if "Customer ID" in df.columns else "CustomerID"

    defects = {
        "cancellation_invoices (Invoice starts with C)": int(inv.str.startswith("C").sum()),
        "negative_quantity": int((qty < 0).sum()),
        "zero_quantity": int((qty == 0).sum()),
        "non_positive_price": int((price <= 0).sum()),
        "missing_customer_id": int(df[cust_col].isna().sum()),
        "missing_description": int(desc.isna().sum()),
        "blank_or_whitespace_description": int(
            desc.fillna("").astype(str).str.strip().eq("").sum()
        ),
        "exact_duplicate_rows": int(df.duplicated().sum()),
        "non_numeric_stockcode": int(
            (~df["StockCode"].astype(str).str.match(r"^\d{5}[A-Za-z]*$")).sum()
        ),
    }
    report["data_quality"] = {
        k: {"rows": v, "percent_of_total": pct(v, total)} for k, v in defects.items()
    }

    print(f"\n{'='*64}\nDATA-QUALITY CATALOGUE (real defects, measured)\n{'='*64}")
    for k, v in defects.items():
        print(f"  {v:>8,}  {pct(v,total):>7.3f}%  {k}")

    # what the odd stock codes actually are - these are the "bad rows" item 3 must handle
    odd = df.loc[
        ~df["StockCode"].astype(str).str.match(r"^\d{5}[A-Za-z]*$"), "StockCode"
    ].astype(str).value_counts().head(12)
    report["data_quality"]["non_numeric_stockcode_examples"] = odd.to_dict()
    print("\n  non-numeric StockCode values (top 12):")
    for code, n in odd.items():
        print(f"    {n:>7,}  {code!r}")

    # --- candidate simulator parameters -----------------------------------
    clean = df[(qty > 0) & (price > 0) & ~inv.str.startswith("C")]
    lines = clean.groupby("Invoice").size()
    hours = pd.to_datetime(clean["InvoiceDate"], errors="coerce").dt.hour
    hour_counts = hours.value_counts().sort_index()

    report["candidate_parameters"] = {
        "clean_rows": int(len(clean)),
        "invoices": int(lines.nunique() if lines.empty else len(lines)),
        "lines_per_invoice": {
            "mean": round(float(lines.mean()), 3),
            "median": float(lines.median()),
            "p90": float(lines.quantile(0.90)),
            "p99": float(lines.quantile(0.99)),
            "max": int(lines.max()),
        },
        "unit_price": {
            "mean": round(float(clean["Price"].mean()), 4),
            "median": float(clean["Price"].median()),
            "p90": float(clean["Price"].quantile(0.90)),
            "p99": float(clean["Price"].quantile(0.99)),
        },
        "hour_of_day_counts": {int(h): int(n) for h, n in hour_counts.items()},
        "countries": int(clean["Country"].nunique()),
        "top_countries": clean["Country"].value_counts().head(5).to_dict(),
    }

    print(f"\n{'='*64}\nCANDIDATE SIMULATOR PARAMETERS\n{'='*64}")
    print(f"clean rows: {len(clean):,}   invoices: {len(lines):,}")
    print(f"lines per invoice:  mean {lines.mean():.2f}  median {lines.median():.0f}  "
          f"p90 {lines.quantile(.9):.0f}  p99 {lines.quantile(.99):.0f}  max {lines.max()}")
    print(f"unit price:         mean {clean['Price'].mean():.2f}  "
          f"median {clean['Price'].median():.2f}  p99 {clean['Price'].quantile(.99):.2f}")
    print("\nhour-of-day shape (this is the one we must NOT reuse for a store):")
    peak = hour_counts.max()
    for h, n in hour_counts.items():
        bar = "#" * int(40 * n / peak)
        print(f"  {h:02d}:00 {n:>8,} {bar}")

    if len(sys.argv) > 2:
        Path(sys.argv[2]).write_text(json.dumps(report, indent=2, default=str))
        print(f"\nreport written -> {sys.argv[2]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
