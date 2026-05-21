Defined entity: customer_id; features: past_txns, avg_amount
Used local Redis + Parquet as online/offline store
Feature freshness managed with time-to-live policy
Feast reduced pipeline complexity in batch/online setups

# Feature Store Design Notes

## Scope

This project builds a reusable Feast feature store over the PaySim transaction CSV. The store supports:

- offline point-in-time joins for model training
- online feature retrieval from Redis for serving
- batch materialization from Parquet
- simulated streaming updates through Feast PushSource

## Entities

`customer_id` maps to PaySim `nameOrig`. It is the stable account-level entity used for historical behavior features.

`transaction_id` is generated from row order as `T000000000000`, `T000000000001`, and so on. PaySim does not include a natural transaction key, so a deterministic synthetic key is required for transaction-level features.

## Feature Views

`customer_transaction_stats` contains historical customer features:

- `past_txns`
- `avg_amount`
- `total_amount`
- `max_amount`
- `last_amount`
- prior counts by transaction type

These are computed from transactions before the current row. That keeps training features closer to what would be known at inference time.

`transaction_risk_signals` contains current transaction features:

- amount and balances
- origin and destination balance deltas
- amount-to-old-balance ratio
- transaction type indicators
- merchant destination flag
- PaySim `isFlaggedFraud`

The fraud label `isFraud` is not registered as a Feast feature. It is kept only in `training_entity.parquet` so it can be joined to features during offline training.

## Storage

Parquet is used as the local offline store because it is compact, columnar, and directly supported by Feast's local provider.

Redis is used as the online store because it provides low-latency key-value access for serving. The Redis key TTL is set in `feature_store.yaml` with `key_ttl_seconds: 604800`.

## Freshness and TTL

The customer feature view has a 45-day TTL because customer history is useful over a wider window. The transaction feature view has a 7-day TTL because current transaction signals are short-lived.

Materialization uses the generated dataset min/max event timestamps rather than the wall-clock timestamp. PaySim `step` values are converted into synthetic UTC event timestamps beginning at `2024-01-01T00:00:00Z`.

## Batch and Stream Trade-Offs

Batch preparation computes repeatable Parquet files from the raw CSV, then Feast materializes the latest values to Redis.

Streaming is represented with Feast PushSource. `scripts/push_stream_features.py` pushes fresh customer and transaction rows to the online store. A production version would replace this script with a Kafka/Flink/Spark Streaming consumer that computes the same schemas and calls `FeatureStore.push`.

## Monitoring

`scripts/monitor_features.py` provides basic feature freshness and null-rate alerts. This is intentionally simple and local. In production, these checks should publish metrics to Prometheus/Grafana or an alerting service and compare feature distributions against training baselines.

## Key Design Trade-Offs

The project favors clear Feast workflows over a custom serving layer. Feast owns feature definitions, point-in-time joins, materialization, and online retrieval.

The local file offline store is enough for the provided dataset and learning objective. For larger production data, the same feature definitions can move to a warehouse offline store such as BigQuery, Snowflake, Redshift, Spark, or DuckDB.

The script computes customer features in chunks to avoid loading the full 471 MB CSV at once. It still maintains customer state dictionaries, so very large datasets should eventually move this step to Spark or another distributed engine.
