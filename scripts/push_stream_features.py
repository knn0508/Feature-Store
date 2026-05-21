from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd
from feast import FeatureStore
from feast.data_source import PushMode

from common import DATA_DIR, FEATURE_REPO, require_file


PUSH_MODES = {
    "online": PushMode.ONLINE,
    "offline": PushMode.OFFLINE,
    "online_and_offline": PushMode.ONLINE_AND_OFFLINE,
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Simulate a real-time stream push into Feast.")
    parser.add_argument("--rows", type=int, default=3)
    parser.add_argument(
        "--to",
        choices=sorted(PUSH_MODES),
        default="online",
        help="Push destination. Online is safest for local Redis demos.",
    )
    parser.add_argument("--output-entity-path", default=str(DATA_DIR / "latest_stream_entity_rows.parquet"))
    return parser.parse_args()


def freshen_timestamps(df: pd.DataFrame) -> pd.DataFrame:
    result = df.copy()
    now = pd.Timestamp.utcnow()
    if now.tzinfo is None:
        now = now.tz_localize("UTC")
    else:
        now = now.tz_convert("UTC")
    offsets = pd.to_timedelta(range(len(result)), unit="s")
    result["event_timestamp"] = now + offsets
    result["created_timestamp"] = result["event_timestamp"] + pd.to_timedelta(1, unit="s")
    return result


def main() -> None:
    args = parse_args()
    customer_path = DATA_DIR / "customer_features.parquet"
    transaction_path = DATA_DIR / "transaction_features.parquet"
    require_file(customer_path, "Run the preparation script first.")
    require_file(transaction_path, "Run the preparation script first.")

    customer_df = pd.read_parquet(customer_path).tail(args.rows).reset_index(drop=True)
    transaction_df = pd.read_parquet(transaction_path).tail(args.rows).reset_index(drop=True)

    customer_df = freshen_timestamps(customer_df)
    transaction_df = freshen_timestamps(transaction_df)
    suffix = pd.Timestamp.utcnow().strftime("%Y%m%d%H%M%S")
    transaction_df["transaction_id"] = [
        f"{transaction_id}_stream_{suffix}_{idx}"
        for idx, transaction_id in enumerate(transaction_df["transaction_id"])
    ]

    store = FeatureStore(repo_path=str(FEATURE_REPO))
    mode = PUSH_MODES[args.to]
    store.push("customer_features_push_source", customer_df, to=mode)
    store.push("transaction_features_push_source", transaction_df, to=mode)

    entity_rows = transaction_df[["customer_id", "transaction_id", "event_timestamp"]]
    output_path = Path(args.output_entity_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    entity_rows.to_parquet(output_path, index=False)
    print(f"Pushed {len(transaction_df):,} streamed rows to {args.to}.")
    print(f"Query them with: python3 scripts/query_online.py --entity-path {output_path}")


if __name__ == "__main__":
    main()

