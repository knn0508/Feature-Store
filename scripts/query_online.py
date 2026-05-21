from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd
from feast import FeatureStore

from common import DATA_DIR, FEATURE_REPO, FEATURE_SERVICE_NAME, require_file


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Fetch online feature vectors from Feast.")
    parser.add_argument("--entity-path", default=str(DATA_DIR / "online_sample.parquet"))
    parser.add_argument("--limit", type=int, default=5)
    parser.add_argument("--output-path", default=str(DATA_DIR / "online_features_sample.parquet"))
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    entity_path = Path(args.entity_path)
    require_file(entity_path, "Run preparation and materialization first.")

    entity_df = pd.read_parquet(entity_path).tail(args.limit)
    entity_rows = entity_df[["customer_id", "transaction_id"]].to_dict(orient="records")

    store = FeatureStore(repo_path=str(FEATURE_REPO))
    feature_service = store.get_feature_service(FEATURE_SERVICE_NAME)
    online_features = store.get_online_features(
        features=feature_service,
        entity_rows=entity_rows,
    ).to_dict()
    result = pd.DataFrame(online_features)

    output_path = Path(args.output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    result.to_parquet(output_path, index=False)
    print(result.to_string(index=False))
    print(f"Wrote online feature sample to {output_path}")


if __name__ == "__main__":
    main()

