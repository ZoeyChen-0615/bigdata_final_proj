#!/usr/bin/env bash
# Reset ONLY this project's live state: stop our stream job, drop+recreate our zoeychen_* live HBase tables, delete our
# checkpoints and our Kafka topic. Batch outputs (Hive/Parquet/KPIs/model) are kept.
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$ECOM_HOME"
[ -f stream.pid ] && kill "$(cat stream.pid)" 2>/dev/null || true; rm -f stream.pid; sleep 3
$PY - <<PYEOF
import hbase_store as hs
hs.drop_tables(); hs.ensure_tables()
print("live HBase tables reset:", [hs.tname(t) for t in hs.LIVE_TABLES])
PYEOF
hdfs dfs -rm -r -f -skipTrash /user/hadoop/zoeychen_ecom/checkpoints >/dev/null 2>&1 || true
rm -f data/processed/injected_manifest.jsonl
$KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BS" --command-config ~/client.properties --delete --topic "$KAFKA_TOPIC" 2>/dev/null || true
sleep 3
$KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BS" --command-config ~/client.properties --create --if-not-exists --topic "$KAFKA_TOPIC" --partitions 3 2>&1 | tail -1
echo "live state reset (topic $KAFKA_TOPIC, checkpoints, serving tables, manifest)"
