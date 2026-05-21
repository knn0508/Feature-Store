from __future__ import annotations

import argparse

import pandas as pd
from feast import FeatureStore

from common import FEATURE_REPO, load_metadata


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Materialize Feast features into the online store.")
    parser.add_argument(
        "--hours-back",
        type=float,
        default=None,
        help="Materialize only this many hours before the max dataset timestamp.",
    )
    parser.add_argument(
        "--feature-view",
        action="append",
        dest="feature_views",
        help="Optional feature view to materialize. Can be supplied multiple times.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    metadata = load_metadata()
    min_timestamp = pd.Timestamp(metadata["min_event_timestamp"])
    max_timestamp = pd.Timestamp(metadata["max_event_timestamp"]) + pd.Timedelta(seconds=1)
    if args.hours_back is not None:
        start_timestamp = max_timestamp - pd.Timedelta(hours=args.hours_back)
    else:
        start_timestamp = min_timestamp - pd.Timedelta(seconds=1)

    store = FeatureStore(repo_path=str(FEATURE_REPO))
    start = start_timestamp.to_pydatetime()
    end = max_timestamp.to_pydatetime()
    print(f"Materializing {start} to {end} into the configured online store.")
    print("Redis must be running at localhost:6379 for this project configuration.")
    store.materialize(
        start_date=start,
        end_date=end,
        feature_views=args.feature_views,
    )


if __name__ == "__main__":
    main()
