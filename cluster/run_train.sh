#!/usr/bin/env bash
# Spark ML KMeans training on YARN; model saved to HDFS, P99 distance threshold stored in HBase.
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$ECOM_HOME"
export SERVING_STORE=hbase
PYSPARK_DRIVER_PYTHON=$PY PYSPARK_PYTHON=/usr/bin/python3.11 spark-submit --master yarn --deploy-mode client \
  --name zoeychen-ecom-ml --num-executors 3 --executor-cores 2 --executor-memory 2g --driver-memory 2g \
  ml/train_kmeans.py
