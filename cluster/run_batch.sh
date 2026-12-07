#!/usr/bin/env bash
# Batch layer on the cluster: spark-submit on YARN (executors use the system python3.11; the HBase writes happen on the driver,
# which uses the private venv that has happybase).
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$ECOM_HOME"
PYSPARK_DRIVER_PYTHON=$PY PYSPARK_PYTHON=/usr/bin/python3.11 spark-submit --master yarn --deploy-mode client \
  --name zoeychen-ecom-batch --num-executors 3 --executor-cores 2 --executor-memory 2g --driver-memory 2g \
  --conf spark.yarn.appMasterEnv.PYTHONPATH=$ECOM_HOME --conf spark.executorEnv.PYTHONPATH=$ECOM_HOME \
  cluster/batch_etl.py "$@"
