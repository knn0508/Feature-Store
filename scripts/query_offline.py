from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd
from feast import FeatureStore

from common import DATA_DIR, FEATURE_REPO, FEATURE_REFS, require_file


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build an offline training set with Feast.")
    parser.add_argument("--entity-path", default=str(DATA_DIR / "training_entity.parquet"))
    parser.add_argument("--output-path", default=str(DATA_DIR / "training_dataset.parquet"))
    parser.add_argument("--sample-size", type=int, default=50_000)
    parser.add_argument("--random-state", type=int, default=7)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    entity_path = Path(args.entity_path)
    require_file(entity_path, "Run the preparation script first.")

    entity_df = pd.read_parquet(entity_path)
    if args.sample_size and len(entity_df) > args.sample_size:
        entity_df = (
            entity_df.sample(args.sample_size, random_state=args.random_state)
            .sort_values("event_timestamp")
            .reset_index(drop=True)
        )

    store = FeatureStore(repo_path=str(FEATURE_REPO))
    training_df = store.get_historical_features(
        entity_df=entity_df,
        features=FEATURE_REFS,
    ).to_df()

    output_path = Path(args.output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    training_df.to_parquet(output_path, index=False)
    print(f"Wrote {len(training_df):,} training rows to {output_path}")
    print(training_df.head(10).to_string(index=False))


if __name__ == "__main__":
    main()

