from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from common import DATA_DIR, load_metadata, require_file


FEATURE_FILES = {
    "customer_transaction_stats": DATA_DIR / "customer_features.parquet",
    "transaction_risk_signals": DATA_DIR / "transaction_features.parquet",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Basic feature freshness and quality alerts.")
    parser.add_argument("--max-age-hours", type=float, default=24.0)
    parser.add_argument("--max-null-rate", type=float, default=0.01)
    parser.add_argument("--as-of", default="now", help="Use 'now' or 'max-data'.")
    parser.add_argument("--fail-on-alert", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    metadata = load_metadata()
    if args.as_of == "max-data":
        as_of = pd.Timestamp(metadata["max_event_timestamp"])
    else:
        as_of = pd.Timestamp.utcnow()
        if as_of.tzinfo is None:
            as_of = as_of.tz_localize("UTC")
        else:
            as_of = as_of.tz_convert("UTC")

    alerts: list[str] = []
    for feature_view, path in FEATURE_FILES.items():
        require_file(path, "Run the preparation script first.")
        df = pd.read_parquet(path)
        max_event_timestamp = pd.Timestamp(df["event_timestamp"].max())
        age_hours = (as_of - max_event_timestamp).total_seconds() / 3600.0
        if age_hours > args.max_age_hours:
            alerts.append(
                f"{feature_view}: stale by {age_hours:.2f}h "
                f"(threshold {args.max_age_hours:.2f}h)"
            )

        feature_columns = [
            col for col in df.columns if col not in {"event_timestamp", "created_timestamp"}
        ]
        null_rates = df[feature_columns].isna().mean().sort_values(ascending=False)
        bad_null_rates = null_rates[null_rates > args.max_null_rate]
        for column, rate in bad_null_rates.items():
            alerts.append(
                f"{feature_view}.{column}: null rate {rate:.4f} "
                f"(threshold {args.max_null_rate:.4f})"
            )

        print(
            f"{feature_view}: rows={len(df):,}, "
            f"min_ts={df['event_timestamp'].min()}, max_ts={max_event_timestamp}, "
            f"age_hours={age_hours:.2f}"
        )

    if alerts:
        print("\nAlerts:")
        for alert in alerts:
            print(f"- {alert}")
        if args.fail_on_alert:
            raise SystemExit(2)
    else:
        print("\nNo feature quality alerts.")


if __name__ == "__main__":
    main()

