# PaySim Feast Feature Store

Reusable feature store for PaySim fraud modeling with:

- Feast feature repository in `feature_repo/`
- Parquet offline sources generated from `PS_20174392719_1491204439457_log.csv`
- Redis online store for low-latency inference
- Batch materialization plus PushSource-based streaming updates
- Offline and online feature vector query examples

## Dataset Source

This project uses the PaySim mobile money fraud dataset from Kaggle: <https://www.kaggle.com/datasets/ealaxi/paysim1>.

## Project Layout

```text
.
├── PS_20174392719_1491204439457_log.csv
├── feature_repo/
│   ├── feature_store.yaml
│   └── features.py
├── scripts/
│   ├── prepare_paysim_features.py
│   ├── materialize.py
│   ├── query_offline.py
│   ├── query_online.py
│   ├── push_stream_features.py
│   └── monitor_features.py
└── notebooks/
    └── training_and_serving.ipynb
```

## Setup

```bash
make install
make redis-up
```

If you do not use `make`:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
docker compose up -d redis
```

## Prepare Parquet Offline Sources

Full dataset:

```bash
source .venv/bin/activate
python3 scripts/prepare_paysim_features.py --csv-path PS_20174392719_1491204439457_log.csv
```

Fast smoke run:

```bash
source .venv/bin/activate
python3 scripts/prepare_paysim_features.py --csv-path PS_20174392719_1491204439457_log.csv --limit 250000
```

Generated files:

- `feature_repo/data/customer_features.parquet`
- `feature_repo/data/transaction_features.parquet`
- `feature_repo/data/training_entity.parquet`
- `feature_repo/data/online_sample.parquet`
- `feature_repo/data/metadata.json`

## Register and Materialize

```bash
source .venv/bin/activate
cd feature_repo
feast apply
cd ..
python3 scripts/materialize.py
```

`scripts/materialize.py` uses the min/max timestamps in `metadata.json`. This matters because the PaySim timestamps are synthetic; materializing to the current wall-clock time would miss the generated event window because the feature views enforce TTLs.

For quick full-data verification, materialize only the latest window:

```bash
python3 scripts/materialize.py --hours-back 2
```

## Query Offline Features for Training

```bash
source .venv/bin/activate
python3 scripts/query_offline.py --sample-size 50000
```

This creates `feature_repo/data/training_dataset.parquet`, a point-in-time correct training frame with the `is_fraud` label.

## Query Online Features for Serving

After materialization:

```bash
source .venv/bin/activate
python3 scripts/query_online.py --limit 5
```

This fetches vectors from Redis through Feast's online serving API.

## Simulate Streaming Features

The feature repo uses Feast `PushSource` objects for customer and transaction feature views. Push fresh values into Redis:

```bash
source .venv/bin/activate
python3 scripts/push_stream_features.py --rows 3 --to online
python3 scripts/query_online.py --entity-path feature_repo/data/latest_stream_entity_rows.parquet
```

For a production stream, the same push call can be made from a Kafka/Flink/Spark Streaming consumer after computing features.

## Monitoring

```bash
source .venv/bin/activate
python3 scripts/monitor_features.py --as-of max-data
```

The script checks freshness and null rates. Use `--fail-on-alert` in CI or orchestration.

## Feature Sets

Customer entity: `customer_id`

- `past_txns`
- `avg_amount`
- `total_amount`
- `max_amount`
- `last_amount`
- prior transaction type counts

Transaction entity: `transaction_id`

- amount and balance deltas
- amount-to-balance ratio
- transaction type indicators
- merchant destination flag
- PaySim flagged-fraud flag
