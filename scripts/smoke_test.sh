#!/usr/bin/env bash
# End-to-end smoke test from a clean live state. Uses whichever dataset the batch picks (real Olist if present, else the
# SYNTHETIC fixture). Checks: batch -> Hive/Parquet -> KPIs, ML model, Kafka -> Spark -> Postgres, alerts for injected
# cases, no spurious alerts source mix-up, API, restart/replay idempotency, inactivity detection, DB-outage error path.
set -euo pipefail
cd "$(dirname "$0")/.."
PASS=0; FAIL=0
q() { scripts/psql.sh -tA -c "$1" | tr -d '[:space:]'; }
check() { # name expected actual
  if [ "$2" = "$3" ]; then echo "  PASS  $1 ($3)"; PASS=$((PASS+1)); else echo "  FAIL  $1 (expected $2, got $3)"; FAIL=$((FAIL+1)); fi; }
ge() { if [ "$2" -ge "$3" ]; then echo "  PASS  $1 ($2 >= $3)"; PASS=$((PASS+1)); else echo "  FAIL  $1 ($2 < $3)"; FAIL=$((FAIL+1)); fi; }
wait_for() { # description, sql, expected, timeout_s
  for _ in $(seq 1 "$4"); do [ "$(q "$2")" = "$3" ] && return 0; sleep 1; done; echo "  (timed out waiting for $1)"; return 1; }

echo "== 1. clean live state + batch + model"
scripts/reset_demo.sh >/dev/null 2>&1
scripts/run_batch.sh > /tmp/smoke_batch.log 2>&1 || { tail -30 /tmp/smoke_batch.log; exit 1; }
grep -q "status\": \"PASS\"" /tmp/smoke_batch.log && check "batch data-quality checks" PASS PASS || check "batch data-quality checks" PASS FAIL
check "fact_order rows == distinct orders" "$(q "select metric_value from batch_kpis where metric_key='total_orders'")" "$(grep -o '"fact_order_distinct": [0-9]*' /tmp/smoke_batch.log | grep -o '[0-9]*$')"
grep -c "^== Q" /tmp/smoke_batch.log | { read n; ge "Hive analytical queries run" "$n" 3; }
scripts/train_model.sh > /tmp/smoke_ml.log 2>&1 && check "Spark ML model trained+saved" 1 "$([ -d data/models/kmeans_pipeline ] && echo 1 || echo 0)"

echo "== 2. streaming + producer"
scripts/start_stream.sh >/dev/null 2>&1
scripts/start_producer.sh --rate 50 --limit 300 --inject-anomalies --run-id smoke --seed 3 --malformed-every 100 > /tmp/smoke_prod.log 2>&1
EXPECT=$(grep -c . data/processed/injected_manifest.jsonl); TOTAL=$((300 + EXPECT))
wait_for "all events" "select count(*) from live_order_events" "$TOTAL" 90 || true
check "events persisted (300 replay + $EXPECT injected)" "$TOTAL" "$(q 'select count(*) from live_order_events')"
check "injected events labelled synthetic" "$EXPECT" "$(q "select count(*) from live_order_events where source='synthetic_injection'")"
for d in high_amount high_item_count customer_burst kmeans_distance; do
  ge "alert detector $d fired for injected case" "$(q "select count(*) from anomaly_alerts where detector='$d' and source='synthetic_injection'")" 1; done
check "all alerts carry a reason" 0 "$(q "select count(*) from anomaly_alerts where coalesce(reason,'')=''")"
ge "malformed messages rejected & counted" "$(q 'select count(*) from rejected_events')" 1
ge "live KPI windows written" "$(q 'select count(*) from live_kpi_windows')" 1
check "per-minute windows sum to event count" "$TOTAL" "$(q "select sum(orders) from live_kpi_windows where extract(second from window_start)=0")"

echo "== 3. API"
docker compose up -d --wait api >/dev/null 2>&1
for p in health metrics/historical metrics/live sales/categories orders/recent alerts/recent pipeline/status; do
  check "GET /$p" 200 "$(curl -s -o /dev/null -w '%{http_code}' localhost:8000/$p)"; done

echo "== 4. restart + replay idempotency"
B_EV=$(q 'select count(*) from live_order_events'); B_AL=$(q 'select count(*) from anomaly_alerts')
B_WIN=$(q "select count(*)||'/'||sum(orders) from live_kpi_windows")
docker compose --profile stream restart stream >/dev/null 2>&1
sleep 25
check "restart with checkpoint: events unchanged" "$B_EV" "$(q 'select count(*) from live_order_events')"
check "restart with checkpoint: alerts unchanged" "$B_AL" "$(q 'select count(*) from anomaly_alerts')"
echo "  -- now deleting ALL checkpoints so Spark re-reads the whole topic from offset 0 (forced replay)"
docker compose --profile stream stop stream >/dev/null 2>&1
docker compose --profile jobs run --rm batch sh -c 'rm -rf /app/data/checkpoints' >/dev/null 2>&1
docker compose --profile stream up -d stream >/dev/null 2>&1
sleep 45
check "forced replay: events not duplicated" "$B_EV" "$(q 'select count(*) from live_order_events')"
check "forced replay: alerts not duplicated" "$B_AL" "$(q 'select count(*) from anomaly_alerts')"
check "forced replay: KPI windows identical" "$B_WIN" "$(q "select count(*)||'/'||sum(orders) from live_kpi_windows")"

echo "== 5. inactivity is reflected after the producer stops"
sleep 35
check "ingest_activity becomes idle" idle "$(curl -s localhost:8000/pipeline/status | python3 -c 'import sys,json;print(json.load(sys.stdin)["ingest_activity"])')"
check "event count frozen" "$B_EV" "$(q 'select count(*) from live_order_events')"

echo "== 6. API reports DB outage honestly"
docker compose stop postgres >/dev/null 2>&1
check "GET /health -> 503 when postgres is down" 503 "$(curl -s -o /dev/null -w '%{http_code}' localhost:8000/health)"
check "GET /orders/recent -> 503 when postgres is down" 503 "$(curl -s -o /dev/null -w '%{http_code}' localhost:8000/orders/recent)"
docker compose up -d --wait postgres >/dev/null 2>&1

echo; echo "SMOKE TEST: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
