#!/usr/bin/env bash
# Spark Structured Streaming (local[4] on the master node, so happybase from the private venv is available in the sink
# python workers) reading MSK Kafka with IAM auth and writing HBase. Runs in the background; log: stream.log
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$ECOM_HOME"
[ -f stream.pid ] && kill -0 "$(cat stream.pid)" 2>/dev/null && { echo "stream already running (pid $(cat stream.pid))"; exit 0; }
PYSPARK_DRIVER_PYTHON=$PY PYSPARK_PYTHON=$PY nohup spark-submit --master 'local[4]' --name zoeychen-ecom-stream \
  --jars "$KAFKA_JARS" --driver-memory 3g cluster/stream_job.py > stream.log 2>&1 &
echo $! > stream.pid
echo "stream started pid $(cat stream.pid)"
