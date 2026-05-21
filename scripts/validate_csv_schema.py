from __future__ import annotations

import argparse
import csv
from pathlib import Path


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

NUMERIC_COLUMNS = {
    "step": int,
    "amount": float,
    "oldbalanceOrg": float,
    "newbalanceOrig": float,
    "oldbalanceDest": float,
    "newbalanceDest": float,
    "isFraud": int,
    "isFlaggedFraud": int,
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate the PaySim CSV schema without pandas.")
    parser.add_argument("--csv-path", default="PS_20174392719_1491204439457_log.csv")
    parser.add_argument("--sample-rows", type=int, default=1000)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    csv_path = Path(args.csv_path)
    if not csv_path.exists():
        raise FileNotFoundError(csv_path)

    with csv_path.open(newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != EXPECTED_COLUMNS:
            raise ValueError(f"Unexpected CSV header: {reader.fieldnames}")

        rows_seen = 0
        for row in reader:
            rows_seen += 1
            for column, caster in NUMERIC_COLUMNS.items():
                caster(row[column])
            if rows_seen >= args.sample_rows:
                break

    print(f"Validated header and {rows_seen:,} sample rows from {csv_path}.")


if __name__ == "__main__":
    main()

