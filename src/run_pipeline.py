"""
Texas Energy and Weather Pipeline - local run.

Reads the synthetic sample CSV, applies Silver-style cleaning and data
quality checks, builds Gold KPI tables, writes them to output/, and
prints a summary. Pure Python + pandas, no cloud services required.

Usage:
    python3 src/run_pipeline.py
    python3 src/run_pipeline.py --input data/sample/texas_energy_weather.csv --output-dir output
"""

import argparse
import json
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = PROJECT_ROOT / "data" / "sample" / "texas_energy_weather.csv"
DEFAULT_OUTPUT = PROJECT_ROOT / "output"

REQUIRED_COLUMNS = [
    "date",
    "avg_temp_f",
    "humidity_pct",
    "demand_mw",
    "wind_generation_mw",
    "ercot_zone",
]


def temp_band(temp_f):
    if temp_f < 50:
        return "Below 50F"
    if temp_f < 65:
        return "50-65F"
    if temp_f < 80:
        return "65-80F"
    if temp_f < 95:
        return "80-95F"
    return "95F+"


TEMP_BAND_ORDER = ["Below 50F", "50-65F", "65-80F", "80-95F", "95F+"]


def load_bronze(path):
    df = pd.read_csv(path)
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    return df


def clean_silver(df):
    """Silver cleaning + DQ. Returns (clean_df, dq_report)."""
    raw_rows = len(df)
    out = df.copy()
    out["date"] = pd.to_datetime(out["date"], errors="coerce")
    for col in ["avg_temp_f", "humidity_pct", "demand_mw", "wind_generation_mw"]:
        out[col] = pd.to_numeric(out[col], errors="coerce")
    out["ercot_zone"] = out["ercot_zone"].astype(str).str.strip().str.title()

    out = out.drop_duplicates(subset=["date", "ercot_zone"], keep="first")
    after_dedupe = len(out)

    valid = (
        out["date"].notna()
        & out["avg_temp_f"].between(-20, 130)
        & out["humidity_pct"].between(0, 100)
        & (out["demand_mw"] > 0)
        & (out["wind_generation_mw"] >= 0)
        & (out["ercot_zone"] != "")
        & (out["ercot_zone"].str.lower() != "nan")
    )
    out = out[valid].copy().sort_values("date").reset_index(drop=True)

    out["year_month"] = out["date"].dt.strftime("%Y-%m")
    out["month_name"] = out["date"].dt.strftime("%Y-%m")
    out["temp_band"] = out["avg_temp_f"].apply(temp_band)
    out["net_demand_mw"] = (out["demand_mw"] - out["wind_generation_mw"]).round(1)
    out["wind_share_pct"] = (
        out["wind_generation_mw"] / out["demand_mw"] * 100
    ).round(2)

    dq = {
        "raw_rows": int(raw_rows),
        "rows_after_dedupe": int(after_dedupe),
        "silver_rows": int(len(out)),
        "rows_rejected": int(raw_rows - len(out)),
        "null_dates": int(out["date"].isna().sum()),
        "zones": sorted(out["ercot_zone"].unique().tolist()),
        "date_min": str(out["date"].min().date()),
        "date_max": str(out["date"].max().date()),
    }
    return out, dq


def gold_kpis(silver):
    demand_by_zone = (
        silver.groupby("ercot_zone")
        .agg(
            days=("date", "count"),
            avg_demand_mw=("demand_mw", "mean"),
            peak_demand_mw=("demand_mw", "max"),
            avg_temp_f=("avg_temp_f", "mean"),
            avg_wind_generation_mw=("wind_generation_mw", "mean"),
            avg_wind_share_pct=("wind_share_pct", "mean"),
        )
        .round(1)
        .reset_index()
        .sort_values("avg_demand_mw", ascending=False)
    )

    demand_by_month = (
        silver.groupby("year_month")
        .agg(
            days=("date", "count"),
            avg_demand_mw=("demand_mw", "mean"),
            peak_demand_mw=("demand_mw", "max"),
            avg_temp_f=("avg_temp_f", "mean"),
            avg_humidity_pct=("humidity_pct", "mean"),
            avg_wind_share_pct=("wind_share_pct", "mean"),
        )
        .round(1)
        .reset_index()
        .sort_values("year_month")
    )

    demand_by_temp_band = (
        silver.groupby("temp_band")
        .agg(
            days=("date", "count"),
            avg_demand_mw=("demand_mw", "mean"),
            peak_demand_mw=("demand_mw", "max"),
            avg_temp_f=("avg_temp_f", "mean"),
        )
        .round(1)
        .reindex([b for b in TEMP_BAND_ORDER if b in silver["temp_band"].unique()])
        .reset_index()
    )

    peak_days = silver.nlargest(10, "demand_mw")[
        [
            "date",
            "ercot_zone",
            "avg_temp_f",
            "humidity_pct",
            "demand_mw",
            "wind_generation_mw",
            "net_demand_mw",
            "wind_share_pct",
        ]
    ].copy()
    peak_days["date"] = peak_days["date"].dt.strftime("%Y-%m-%d")

    peak_row = silver.loc[silver["demand_mw"].idxmax()]
    summary = {
        "total_days": int(len(silver)),
        "date_min": str(silver["date"].min().date()),
        "date_max": str(silver["date"].max().date()),
        "zones": sorted(silver["ercot_zone"].unique().tolist()),
        "avg_demand_mw": round(float(silver["demand_mw"].mean()), 1),
        "peak_demand_mw": float(silver["demand_mw"].max()),
        "peak_demand_date": str(peak_row["date"].date()),
        "peak_demand_zone": str(peak_row["ercot_zone"]),
        "peak_demand_temp_f": float(peak_row["avg_temp_f"]),
        "min_demand_mw": float(silver["demand_mw"].min()),
        "avg_temp_f": round(float(silver["avg_temp_f"].mean()), 1),
        "avg_humidity_pct": round(float(silver["humidity_pct"].mean()), 1),
        "avg_wind_generation_mw": round(
            float(silver["wind_generation_mw"].mean()), 1
        ),
        "avg_wind_share_pct": round(float(silver["wind_share_pct"].mean()), 2),
        "avg_net_demand_mw": round(float(silver["net_demand_mw"].mean()), 1),
        "corr_demand_temp": round(
            float(silver["demand_mw"].corr(silver["avg_temp_f"])), 4
        ),
        "corr_demand_humidity": round(
            float(silver["demand_mw"].corr(silver["humidity_pct"])), 4
        ),
        "corr_demand_wind": round(
            float(silver["demand_mw"].corr(silver["wind_generation_mw"])), 4
        ),
    }
    return summary, demand_by_zone, demand_by_month, demand_by_temp_band, peak_days


def main():
    parser = argparse.ArgumentParser(description="Texas energy weather pipeline")
    parser.add_argument("--input", default=str(DEFAULT_INPUT))
    parser.add_argument("--output-dir", default=str(DEFAULT_OUTPUT))
    args = parser.parse_args()

    input_path = Path(args.input)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    bronze = load_bronze(input_path)
    silver, dq = clean_silver(bronze)
    summary, by_zone, by_month, by_band, peak_days = gold_kpis(silver)

    silver_out = silver.copy()
    silver_out["date"] = silver_out["date"].dt.strftime("%Y-%m-%d")
    silver_out.to_csv(output_dir / "silver_energy_weather.csv", index=False)
    by_zone.to_csv(output_dir / "gold_demand_by_zone.csv", index=False)
    by_month.to_csv(output_dir / "gold_demand_by_month.csv", index=False)
    by_band.to_csv(output_dir / "gold_demand_by_temp_band.csv", index=False)
    peak_days.to_csv(output_dir / "gold_peak_days.csv", index=False)
    with open(output_dir / "summary.json", "w", encoding="utf-8") as fh:
        json.dump({"dq": dq, "summary": summary}, fh, indent=2)

    print("Texas Energy and Weather Pipeline - local run")
    print(f"Input: {input_path}")
    print(f"Bronze rows: {dq['raw_rows']}")
    print(f"Silver rows: {dq['silver_rows']} (rejected: {dq['rows_rejected']})")
    print(f"Date range: {summary['date_min']} to {summary['date_max']}")
    print(f"Zones: {', '.join(summary['zones'])}")
    print(f"Average demand: {summary['avg_demand_mw']:,.1f} MW")
    print(
        f"Peak demand: {summary['peak_demand_mw']:,.0f} MW on "
        f"{summary['peak_demand_date']} ({summary['peak_demand_zone']}, "
        f"{summary['peak_demand_temp_f']:.1f}F)"
    )
    print(f"Average temperature: {summary['avg_temp_f']:.1f}F")
    print(f"Average wind share: {summary['avg_wind_share_pct']:.2f}% of demand")
    print(f"Correlation demand vs temperature: {summary['corr_demand_temp']:.4f}")
    print(f"Correlation demand vs humidity: {summary['corr_demand_humidity']:.4f}")
    print(f"Correlation demand vs wind generation: {summary['corr_demand_wind']:.4f}")
    print("\nDemand by zone:")
    print(by_zone.to_string(index=False))
    print("\nDemand by month:")
    print(by_month.to_string(index=False))
    print("\nDemand by temperature band:")
    print(by_band.to_string(index=False))
    print(f"\nOutputs written to: {output_dir}")


if __name__ == "__main__":
    main()
