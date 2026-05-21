from datetime import timedelta

from feast import Entity, FeatureService, FeatureView, Field, FileSource, Project, PushSource, ValueType
from feast.types import Bool, Float64, Int64, String


project = Project(
    name="paysim_feature_store",
    description="Reusable PaySim fraud feature store for training and online serving.",
)

customer = Entity(
    name="customer",
    join_keys=["customer_id"],
    value_type=ValueType.STRING,
    description="Originating PaySim customer account, mapped from nameOrig.",
)

transaction = Entity(
    name="transaction",
    join_keys=["transaction_id"],
    value_type=ValueType.STRING,
    description="Synthetic transaction identifier generated from the PaySim row order.",
)

customer_features_source = FileSource(
    name="customer_features_source",
    path="data/customer_features.parquet",
    timestamp_field="event_timestamp",
    created_timestamp_column="created_timestamp",
)

transaction_features_source = FileSource(
    name="transaction_features_source",
    path="data/transaction_features.parquet",
    timestamp_field="event_timestamp",
    created_timestamp_column="created_timestamp",
)

customer_features_push_source = PushSource(
    name="customer_features_push_source",
    batch_source=customer_features_source,
)

transaction_features_push_source = PushSource(
    name="transaction_features_push_source",
    batch_source=transaction_features_source,
)

customer_transaction_stats = FeatureView(
    name="customer_transaction_stats",
    entities=[customer],
    ttl=timedelta(days=45),
    schema=[
        Field(name="past_txns", dtype=Int64),
        Field(name="avg_amount", dtype=Float64),
        Field(name="total_amount", dtype=Float64),
        Field(name="max_amount", dtype=Float64),
        Field(name="last_amount", dtype=Float64),
        Field(name="past_cash_out_txns", dtype=Int64),
        Field(name="past_transfer_txns", dtype=Int64),
        Field(name="past_payment_txns", dtype=Int64),
        Field(name="past_cash_in_txns", dtype=Int64),
        Field(name="past_debit_txns", dtype=Int64),
    ],
    online=True,
    source=customer_features_push_source,
    tags={
        "domain": "fraud",
        "source": "paysim",
        "freshness_sla": "45d",
    },
)

transaction_risk_signals = FeatureView(
    name="transaction_risk_signals",
    entities=[transaction],
    ttl=timedelta(days=7),
    schema=[
        Field(name="customer_id", dtype=String),
        Field(name="destination_id", dtype=String),
        Field(name="amount", dtype=Float64),
        Field(name="oldbalance_org", dtype=Float64),
        Field(name="newbalance_orig", dtype=Float64),
        Field(name="oldbalance_dest", dtype=Float64),
        Field(name="newbalance_dest", dtype=Float64),
        Field(name="origin_balance_delta", dtype=Float64),
        Field(name="destination_balance_delta", dtype=Float64),
        Field(name="amount_to_oldbalance_ratio", dtype=Float64),
        Field(name="type_cash_out", dtype=Int64),
        Field(name="type_transfer", dtype=Int64),
        Field(name="type_payment", dtype=Int64),
        Field(name="type_cash_in", dtype=Int64),
        Field(name="type_debit", dtype=Int64),
        Field(name="is_merchant_destination", dtype=Bool),
        Field(name="is_flagged_fraud", dtype=Bool),
    ],
    online=True,
    source=transaction_features_push_source,
    tags={
        "domain": "fraud",
        "source": "paysim",
        "freshness_sla": "7d",
    },
)

fraud_detection_v1 = FeatureService(
    name="fraud_detection_v1",
    features=[
        customer_transaction_stats,
        transaction_risk_signals[
            [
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
        ],
    ],
    tags={"model": "fraud_detection", "version": "v1"},
)
