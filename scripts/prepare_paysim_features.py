from __future__ import annotations

import argparse
import json
from collections import deque
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from common import DATA_DIR, ensure_data_dir


EXPECTED_COLUMNS = [
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
]

TRANSACTION_TYPES = ["CASH_OUT", "TRANSFER", "PAYMENT", "CASH_IN", "DEBIT"]
TYPE_FEATURES = {
    "CASH_OUT": "cash_out",
    "TRANSFER": "transfer",
    "PAYMENT": "payment",
    "CASH_IN": "cash_in",
    "DEBIT": "debit",
}
STATE_FIELDS = [
    "count",
    "sum",
    "max",
    "last_amount",
    "cash_out",
    "transfer",
    "payment",
    "cash_in",
    "debit",
]
TYPE_STATE_INDEX = {
    "CASH_OUT": 4,
    "TRANSFER": 5,
    "PAYMENT": 6,
    "CASH_IN": 7,
    "DEBIT": 8,
}


class ChunkedParquetWriter:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.writer: pq.ParquetWriter | None = None

    def write(self, df: pd.DataFrame) -> None:
        table = pa.Table.from_pandas(df, preserve_index=False)
        if self.writer is None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            if self.path.exists():
                self.path.unlink()
            self.writer = pq.ParquetWriter(self.path, table.schema, compression="snappy")
        self.writer.write_table(table)

    def close(self) -> None:
        if self.writer is not None:
            self.writer.close()
            self.writer = None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Convert PaySim CSV into Feast-ready point-in-time Parquet sources."
    )
    parser.add_argument("--csv-path", default="PS_20174392719_1491204439457_log.csv")
    parser.add_argument("--output-dir", default=str(DATA_DIR))
    parser.add_argument("--chunksize", type=int, default=250_000)
    parser.add_argument("--limit", type=int, default=None, help="Optional row limit for fast local demos.")
    parser.add_argument("--online-sample-size", type=int, default=10)
    parser.add_argument("--start-time", default="2024-01-01T00:00:00Z")
    return parser.parse_args()


def utc_timestamp(value: str) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def iter_csv_chunks(csv_path: Path, chunksize: int, limit: int | None):
    rows_remaining = limit
    for chunk in pd.read_csv(csv_path, chunksize=chunksize):
        if list(chunk.columns) != EXPECTED_COLUMNS:
            raise ValueError(f"Unexpected CSV columns: {list(chunk.columns)}")
        if rows_remaining is not None:
            if rows_remaining <= 0:
                break
            chunk = chunk.head(rows_remaining)
            rows_remaining -= len(chunk)
        if not chunk.empty:
            yield chunk


def add_ids_and_timestamps(
    chunk: pd.DataFrame,
    row_offset: int,
    base_time: pd.Timestamp,
    step_counts: dict[int, int],
) -> pd.DataFrame:
    chunk = chunk.reset_index(drop=True).copy()
    row_numbers = pd.RangeIndex(row_offset, row_offset + len(chunk))
    chunk["transaction_id"] = [f"T{idx:012d}" for idx in row_numbers]
    chunk["customer_id"] = chunk["nameOrig"].astype("string")
    chunk["destination_id"] = chunk["nameDest"].astype("string")

    step = chunk["step"].astype("int64")
    prior_in_chunk = chunk.groupby("step", sort=False).cumcount().astype("int64")
    prior_before_chunk = step.map(step_counts).fillna(0).astype("int64")
    within_step_index = prior_before_chunk + prior_in_chunk

    chunk["event_timestamp"] = (
        base_time
        + pd.to_timedelta(step, unit="h")
        + pd.to_timedelta(within_step_index, unit="us")
    )
    chunk["created_timestamp"] = chunk["event_timestamp"] + pd.to_timedelta(1, unit="s")

    for step_value, count in step.value_counts(sort=False).items():
        step_counts[int(step_value)] = step_counts.get(int(step_value), 0) + int(count)
    return chunk


def build_customer_features(
    chunk: pd.DataFrame,
    customer_state: dict[str, list[float]],
) -> pd.DataFrame:
    customer_ids = chunk["customer_id"]
    grouped = chunk.groupby("customer_id", sort=False)

    prior_count_in_chunk = grouped.cumcount().astype("int64")
    prior_sum_in_chunk = grouped["amount"].cumsum() - chunk["amount"]
    prior_max_in_chunk = grouped["amount"].cummax().groupby(customer_ids).shift(1)
    prior_last_in_chunk = grouped["amount"].shift(1)

    state_maps = build_state_maps(customer_ids, customer_state)
    state_count = customer_ids.map(state_maps["count"]).fillna(0).astype("int64")
    state_sum = customer_ids.map(state_maps["sum"]).fillna(0.0).astype("float64")
    state_max = customer_ids.map(state_maps["max"]).astype("float64")
    state_last = customer_ids.map(state_maps["last_amount"]).fillna(0.0).astype("float64")

    past_txns = state_count + prior_count_in_chunk
    total_amount = state_sum + prior_sum_in_chunk
    avg_amount = (total_amount / past_txns.where(past_txns != 0)).fillna(0.0)
    max_amount = pd.concat([state_max, prior_max_in_chunk], axis=1).max(axis=1).fillna(0.0)
    last_amount = prior_last_in_chunk.where(prior_last_in_chunk.notna(), state_last).fillna(0.0)

    customer_features = pd.DataFrame(
        {
            "customer_id": customer_ids,
            "event_timestamp": chunk["event_timestamp"],
            "created_timestamp": chunk["created_timestamp"],
            "past_txns": past_txns.astype("int64"),
            "avg_amount": avg_amount.astype("float64"),
            "total_amount": total_amount.astype("float64"),
            "max_amount": max_amount.astype("float64"),
            "last_amount": last_amount.astype("float64"),
        }
    )

    for txn_type, feature_name in TYPE_FEATURES.items():
        type_indicator = (chunk["type"] == txn_type).astype("int64")
        prior_type_in_chunk = type_indicator.groupby(customer_ids).cumsum() - type_indicator
        state_for_type = state_maps[feature_name]
        state_type_count = customer_ids.map(state_for_type).fillna(0).astype("int64")
        customer_features[f"past_{feature_name}_txns"] = (
            state_type_count + prior_type_in_chunk
        ).astype("int64")

    return customer_features


def build_state_maps(
    customer_ids: pd.Series,
    customer_state: dict[str, list[float]],
) -> dict[str, dict[str, float]]:
    state_maps: dict[str, dict[str, float]] = {field: {} for field in STATE_FIELDS}
    for customer_id in pd.unique(customer_ids):
        state = customer_state.get(str(customer_id))
        if state is None:
            continue
        for index, field in enumerate(STATE_FIELDS):
            value = state[index]
            if value:
                state_maps[field][str(customer_id)] = value
    return state_maps


def build_transaction_features(chunk: pd.DataFrame) -> pd.DataFrame:
    old_balance = chunk["oldbalanceOrg"].astype("float64")
    amount = chunk["amount"].astype("float64")
    ratio = amount / old_balance.where(old_balance != 0)

    transaction_features = pd.DataFrame(
        {
            "transaction_id": chunk["transaction_id"],
            "customer_id": chunk["customer_id"],
            "destination_id": chunk["destination_id"],
            "event_timestamp": chunk["event_timestamp"],
            "created_timestamp": chunk["created_timestamp"],
            "amount": amount,
            "oldbalance_org": old_balance,
            "newbalance_orig": chunk["newbalanceOrig"].astype("float64"),
            "oldbalance_dest": chunk["oldbalanceDest"].astype("float64"),
            "newbalance_dest": chunk["newbalanceDest"].astype("float64"),
            "origin_balance_delta": (
                chunk["oldbalanceOrg"].astype("float64") - chunk["newbalanceOrig"].astype("float64")
            ),
            "destination_balance_delta": (
                chunk["newbalanceDest"].astype("float64") - chunk["oldbalanceDest"].astype("float64")
            ),
            "amount_to_oldbalance_ratio": ratio.fillna(0.0).astype("float64"),
            "is_merchant_destination": chunk["destination_id"].str.startswith("M").astype("bool"),
            "is_flagged_fraud": chunk["isFlaggedFraud"].astype("bool"),
        }
    )

    for txn_type, feature_name in TYPE_FEATURES.items():
        transaction_features[f"type_{feature_name}"] = (chunk["type"] == txn_type).astype("int64")

    ordered_columns = [
        "transaction_id",
        "customer_id",
        "destination_id",
        "event_timestamp",
        "created_timestamp",
        "amount",
        "oldbalance_org",
        "newbalance_orig",
        "oldbalance_dest",
        "newbalance_dest",
        "origin_balance_delta",
        "destination_balance_delta",
        "amount_to_oldbalance_ratio",
        "type_cash_out",
        "type_transfer",
        "type_payment",
        "type_cash_in",
        "type_debit",
        "is_merchant_destination",
        "is_flagged_fraud",
    ]
    return transaction_features[ordered_columns]


def build_training_entities(chunk: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "transaction_id": chunk["transaction_id"],
            "customer_id": chunk["customer_id"],
            "event_timestamp": chunk["event_timestamp"],
            "is_fraud": chunk["isFraud"].astype("int64"),
        }
    )


def update_customer_state(
    chunk: pd.DataFrame,
    customer_state: dict[str, list[float]],
) -> None:
    grouped = chunk.groupby("customer_id", sort=False)
    counts = grouped.size()
    sums = grouped["amount"].sum()
    maxes = grouped["amount"].max()
    last_amounts = grouped["amount"].last()

    type_counts = {
        txn_type: chunk.loc[chunk["type"] == txn_type].groupby("customer_id", sort=False).size()
        for txn_type in TRANSACTION_TYPES
    }

    for customer_id, count in counts.items():
        customer_key = str(customer_id)
        state = customer_state.setdefault(customer_key, [0.0] * len(STATE_FIELDS))
        state[0] += int(count)
        state[1] += float(sums.loc[customer_id])
        state[2] = max(state[2], float(maxes.loc[customer_id]))
        state[3] = float(last_amounts.loc[customer_id])

    for txn_type, per_type_counts in type_counts.items():
        state_index = TYPE_STATE_INDEX[txn_type]
        for customer_id, count in per_type_counts.items():
            customer_key = str(customer_id)
            state = customer_state.setdefault(customer_key, [0.0] * len(STATE_FIELDS))
            state[state_index] += int(count)


def write_metadata(
    output_dir: Path,
    csv_path: Path,
    row_count: int,
    fraud_count: int,
    min_timestamp: pd.Timestamp | None,
    max_timestamp: pd.Timestamp | None,
    limit: int | None,
) -> None:
    metadata = {
        "source_csv": str(csv_path),
        "row_count": row_count,
        "fraud_count": fraud_count,
        "fraud_rate": (fraud_count / row_count) if row_count else 0.0,
        "min_event_timestamp": min_timestamp.isoformat() if min_timestamp is not None else None,
        "max_event_timestamp": max_timestamp.isoformat() if max_timestamp is not None else None,
        "limit": limit,
        "files": {
            "customer_features": str(output_dir / "customer_features.parquet"),
            "transaction_features": str(output_dir / "transaction_features.parquet"),
            "training_entity": str(output_dir / "training_entity.parquet"),
            "online_sample": str(output_dir / "online_sample.parquet"),
        },
    }
    (output_dir / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")


def main() -> None:
    args = parse_args()
    csv_path = Path(args.csv_path)
    if not csv_path.exists():
        raise FileNotFoundError(csv_path)

    ensure_data_dir()
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    customer_writer = ChunkedParquetWriter(output_dir / "customer_features.parquet")
    transaction_writer = ChunkedParquetWriter(output_dir / "transaction_features.parquet")
    training_writer = ChunkedParquetWriter(output_dir / "training_entity.parquet")

    customer_state: dict[str, list[float]] = {}
    step_counts: dict[int, int] = {}
    online_sample: deque[pd.DataFrame] = deque(maxlen=max(args.online_sample_size, 1))

    row_offset = 0
    fraud_count = 0
    min_timestamp: pd.Timestamp | None = None
    max_timestamp: pd.Timestamp | None = None
    base_time = utc_timestamp(args.start_time)

    try:
        for chunk_number, raw_chunk in enumerate(
            iter_csv_chunks(csv_path, args.chunksize, args.limit),
            start=1,
        ):
            chunk = add_ids_and_timestamps(raw_chunk, row_offset, base_time, step_counts)
            customer_features = build_customer_features(
                chunk,
                customer_state,
            )
            transaction_features = build_transaction_features(chunk)
            training_entities = build_training_entities(chunk)

            customer_writer.write(customer_features)
            transaction_writer.write(transaction_features)
            training_writer.write(training_entities)

            if args.online_sample_size > 0:
                online_sample.append(training_entities.tail(args.online_sample_size))

            update_customer_state(
                chunk,
                customer_state,
            )

            row_offset += len(chunk)
            fraud_count += int(chunk["isFraud"].sum())
            chunk_min = chunk["event_timestamp"].min()
            chunk_max = chunk["event_timestamp"].max()
            min_timestamp = chunk_min if min_timestamp is None else min(min_timestamp, chunk_min)
            max_timestamp = chunk_max if max_timestamp is None else max(max_timestamp, chunk_max)
            print(f"Processed chunk {chunk_number}: {row_offset:,} rows")
    finally:
        customer_writer.close()
        transaction_writer.close()
        training_writer.close()

    if online_sample:
        pd.concat(list(online_sample), ignore_index=True).tail(args.online_sample_size).to_parquet(
            output_dir / "online_sample.parquet",
            index=False,
        )

    write_metadata(
        output_dir=output_dir,
        csv_path=csv_path,
        row_count=row_offset,
        fraud_count=fraud_count,
        min_timestamp=min_timestamp,
        max_timestamp=max_timestamp,
        limit=args.limit,
    )
    print(f"Wrote Feast data sources to {output_dir}")
    print(f"Rows: {row_offset:,}; fraud rows: {fraud_count:,}")


if __name__ == "__main__":
    main()
