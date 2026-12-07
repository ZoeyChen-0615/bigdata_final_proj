#!/usr/bin/env bash
# End-to-end smoke test on the cluster from a clean live state (own topic/tables/checkpoints only).
# Kafka(MSK) -> Spark Structured Streaming -> HBase -> API; restart + forced-replay idempotency; inactivity; reject path.
set -uo pipefail
. "$(dirname "$0")/env.sh"; cd "$ECOM_HOME"
PASS=0; FAIL=0
kv() { $PY cluster/counts.py | grep "^$1=" | cut -d= -f2; }
check() { if [ "$2" = "$3" ]; then echo "  PASS  $1 ($3)"; PASS=$((PASS+1)); else echo "  FAIL  $1 (expected $2, got $3)"; FAIL=$((FAIL+1)); fi; }
ge() { if [ "$2" -ge "$3" ]; then echo "  PASS  $1 ($2 >= $3)"; PASS=$((PASS+1)); else echo "  FAIL  $1 ($2 < $3)"; FAIL=$((FAIL+1)); fi; }
wait_ev() { for _ in $(seq 1 $2); do [ "$(kv events)" = "$1" ] && return 0; sleep 2; done; echo "  (timed out waiting for $1 events)"; return 1; }

echo "== 1. clean live state + streaming + producer"
./cluster/reset.sh >/dev/null 2>&1; ./cluster/start_stream.sh >/dev/null 2>&1; sleep 45
./cluster/start_producer.sh --rate 50 --limit 300 --inject-anomalies --run-id smoke --seed 3 --malformed-every 100 >/tmp/zc_smoke_prod.log 2>&1
EXPECT=$(grep -c . data/processed/injected_manifest.jsonl); TOTAL=$((300 + EXPECT))
wait_ev $TOTAL 60 || true
check "events persisted (300 replay + $EXPECT injected)" "$TOTAL" "$(kv events)"
check "injected events labelled synthetic" "$EXPECT" "$(kv synthetic)"
for d in high_amount high_item_count customer_burst kmeans_distance; do
  ge "alert detector $d fired for injected case" "$($PY cluster/counts.py | grep "^alert\[$d:synthetic_injection\]=" | cut -d= -f2 | grep . || echo 0)" 1; done
ge "malformed messages rejected & counted" "$(kv rejects)" 1
ge "live KPI windows written" "$(kv windows)" 1
check "per-minute windows sum to event count" "$TOTAL" "$(kv minute_sum)"

echo "== 2. API (reads HBase)"
for p in health metrics/historical metrics/live sales/categories orders/recent alerts/recent pipeline/status; do
  check "GET /$p" 200 "$(curl -s -o /dev/null -w '%{http_code}' localhost:18761/$p)"; done

echo "== 3. restart with checkpoint, then forced replay from offset 0"
B_EV=$(kv events); B_AL=$(kv alerts); B_WIN="$(kv windows)/$(kv minute_sum)"
kill "$(cat stream.pid)"; rm -f stream.pid; sleep 5; ./cluster/start_stream.sh >/dev/null 2>&1; sleep 60
check "restart with checkpoint: events unchanged" "$B_EV" "$(kv events)"
check "restart with checkpoint: alerts unchanged" "$B_AL" "$(kv alerts)"
echo "  -- deleting OUR checkpoints so Spark re-reads the whole topic from offset 0 (forced replay)"
kill "$(cat stream.pid)"; rm -f stream.pid; sleep 5
hdfs dfs -rm -r -f -skipTrash /user/hadoop/zoeychen_ecom/checkpoints >/dev/null 2>&1
./cluster/start_stream.sh >/dev/null 2>&1; sleep 90
check "forced replay: events not duplicated" "$B_EV" "$(kv events)"
check "forced replay: alerts not duplicated" "$B_AL" "$(kv alerts)"
check "forced replay: KPI windows identical" "$B_WIN" "$(kv windows)/$(kv minute_sum)"

echo "== 4. inactivity is reflected after the producer stops"
sleep 20
check "ingest_activity becomes idle" idle "$(curl -s localhost:18761/pipeline/status | $PY -c 'import sys,json;print(json.load(sys.stdin)["ingest_activity"])')"
check "event count frozen" "$B_EV" "$(kv events)"
echo; echo "SMOKE TEST (cluster): $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
