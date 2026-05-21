# Feature Store Design Notes

This project builds a reusable Feast feature store over the PaySim transaction CSV for both offline training and online serving.

## Entities

`customer_id` maps to PaySim `nameOrig`. It is used for customer history features such as `past_txns` and `avg_amount`.

`transaction_id` is generated from row order because PaySim does not provide a natural transaction key. It is used for current transaction risk signals.

## Feature Sets

`customer_transaction_stats` contains point-in-time customer history:

- `past_txns`
- `avg_amount`
- `total_amount`
- `max_amount`
- `last_amount`
- prior transaction type counts

`transaction_risk_signals` contains current transaction features:

- amount and balance deltas
- amount-to-old-balance ratio
- transaction type indicators
- merchant destination flag
- PaySim `isFlaggedFraud`

`isFraud` is kept as a training label in `training_entity.parquet`; it is not registered as a Feast feature.

## Stores

Parquet is the offline store. It gives a compact local batch source that Feast can use for point-in-time historical joins.

Redis is the online store. It supports low-latency serving after Feast materialization or PushSource updates. Redis key TTL is configured with `key_ttl_seconds: 604800`.

## Freshness

Customer features use a 45-day TTL because historical behavior remains useful longer. Transaction features use a 7-day TTL because current transaction signals are short-lived.

PaySim `step` values are converted to synthetic UTC event timestamps from `2024-01-01T00:00:00Z`. Materialization uses the dataset min/max timestamps from `metadata.json` so Feast does not miss data because of TTL windows.

## Batch and Streaming

Batch ingestion is handled by `scripts/prepare_paysim_features.py`, which produces Feast-ready Parquet files.

Streaming is represented with Feast `PushSource` objects. `scripts/push_stream_features.py` simulates fresh rows pushed into Redis. In production, the same schemas would be produced by Kafka/Flink/Spark Streaming and pushed with `FeatureStore.push`.

## Trade-Offs

The local Parquet store is simple and reproducible for this dataset, but a production deployment should use a warehouse or lakehouse offline store.

The preparation script processes the 471 MB CSV in chunks, but it keeps customer history state in dictionaries. For much larger workloads, this step should move to Spark or another distributed engine.

Feast centralizes feature definitions, point-in-time joins, materialization, and online retrieval, reducing training-serving skew compared with separate training and inference pipelines.
