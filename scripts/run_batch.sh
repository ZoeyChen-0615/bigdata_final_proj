#!/usr/bin/env bash
# Batch layer: Spark ETL -> Parquet + Hive tables/views -> KPIs/thresholds in Postgres -> Hive query demo.
# Uses data/raw (real Olist) if complete, otherwise the SYNTHETIC fixture in data/sample.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f data/sample/olist_orders_dataset.csv ] || python3 scripts/make_synthetic_fixture.py
scripts/init_db.sh
docker compose --profile jobs run --rm batch /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g /app/batch/etl.py
docker compose --profile jobs run --rm batch /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /app/batch/run_queries.py
