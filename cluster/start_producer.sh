#!/usr/bin/env bash
# Replay producer -> kafka-console-producer (IAM authenticated) -> MSK topic. Extra args go to the replay producer.
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$ECOM_HOME"
$PY producer/replay_producer.py --stdout --processed-dir "$PROCESSED_DIR" "$@" \
  | $KAFKA_BIN/kafka-console-producer.sh --bootstrap-server "$BS" --producer.config ~/client.properties --topic "$KAFKA_TOPIC" 
