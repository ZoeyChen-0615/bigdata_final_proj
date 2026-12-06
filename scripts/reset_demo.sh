#!/usr/bin/env bash
# Reset ONLY the live/speed-layer state: stops the stream job, clears live serving tables, Spark checkpoints,
# the Kafka topic and the injected-anomaly manifest. Batch outputs (Parquet/Hive/KPIs/model) are kept.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
TOPIC="${KAFKA_TOPIC:-ecommerce.orders}"
docker compose --profile stream stop stream >/dev/null 2>&1 || true
scripts/init_db.sh >/dev/null 2>&1
scripts/psql.sh -q -c "TRUNCATE live_order_events, live_kpi_windows, anomaly_alerts, rejected_events, pipeline_status;"
docker compose up -d --wait kafka >/dev/null
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$TOPIC" 2>/dev/null || true
sleep 2
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic "$TOPIC" --partitions 3 --replication-factor 1 >/dev/null 2>&1
# checkpoint files are root-owned (written inside the container), so delete them from a container too
docker compose --profile jobs run --rm batch sh -c 'rm -rf /app/data/checkpoints /app/data/processed/injected_manifest.jsonl'
echo "live state reset (topic, checkpoints, serving tables, manifest)"
