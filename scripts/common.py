from __future__ import annotations

import json
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
FEATURE_REPO = ROOT / "feature_repo"
DATA_DIR = FEATURE_REPO / "data"
METADATA_PATH = DATA_DIR / "metadata.json"

FEATURE_SERVICE_NAME = "fraud_detection_v1"

FEATURE_REFS = [
    "customer_transaction_stats:past_txns",
    "customer_transaction_stats:avg_amount",
    "customer_transaction_stats:total_amount",
    "customer_transaction_stats:max_amount",
    "customer_transaction_stats:last_amount",
    "customer_transaction_stats:past_cash_out_txns",
    "customer_transaction_stats:past_transfer_txns",
    "customer_transaction_stats:past_payment_txns",
    "customer_transaction_stats:past_cash_in_txns",
    "customer_transaction_stats:past_debit_txns",
    "transaction_risk_signals:amount",
    "transaction_risk_signals:oldbalance_org",
    "transaction_risk_signals:newbalance_orig",
    "transaction_risk_signals:oldbalance_dest",
    "transaction_risk_signals:newbalance_dest",
    "transaction_risk_signals:origin_balance_delta",
    "transaction_risk_signals:destination_balance_delta",
    "transaction_risk_signals:amount_to_oldbalance_ratio",
    "transaction_risk_signals:type_cash_out",
    "transaction_risk_signals:type_transfer",
    "transaction_risk_signals:type_payment",
    "transaction_risk_signals:type_cash_in",
    "transaction_risk_signals:type_debit",
    "transaction_risk_signals:is_merchant_destination",
    "transaction_risk_signals:is_flagged_fraud",
]


def require_file(path: Path, hint: str) -> None:
    if not path.exists():
        raise FileNotFoundError(f"Missing {path}. {hint}")


def load_metadata() -> dict[str, Any]:
    require_file(
        METADATA_PATH,
        "Run `python3 scripts/prepare_paysim_features.py --csv-path PS_20174392719_1491204439457_log.csv` first.",
    )
    return json.loads(METADATA_PATH.read_text())


def ensure_data_dir() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)

