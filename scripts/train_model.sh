#!/usr/bin/env bash
# Spark ML: train/save the KMeans anomaly-indicator pipeline (requires run_batch.sh first).
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile jobs run --rm batch /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /app/ml/train_kmeans.py
