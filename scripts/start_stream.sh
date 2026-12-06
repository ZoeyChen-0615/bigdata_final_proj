#!/usr/bin/env bash
# Start Kafka (+topic) and the Spark Structured Streaming job (detached). Logs: docker compose logs -f stream
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
scripts/init_db.sh >/dev/null
docker compose up -d --wait kafka
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic "${KAFKA_TOPIC:-ecommerce.orders}" --partitions 3 --replication-factor 1
docker compose --profile stream up -d stream
echo "stream job started; waiting for heartbeat in pipeline_status ..."
for i in $(seq 1 40); do
  if docker compose exec -T postgres sh -c 'psql -tA -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT count(*) FROM pipeline_status WHERE component='"'"'spark_streaming'"'"' AND last_seen_at > now() - interval '"'"'30 seconds'"'"'"' | grep -q '^1$'; then
    echo "streaming job is up"; exit 0; fi
  sleep 3
done
echo "streaming job did not report a heartbeat in time; check: docker compose logs stream" >&2; exit 1
