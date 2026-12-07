"""Kafka producer that REPLAYS historical orders as SIMULATED live input.

Not a real external order feed. Every event keeps `original_order_timestamp` and `source`.
Synthetic anomaly events are marked source='synthetic_injection' and listed in a manifest file
(ground truth for evaluation). Deterministic for a given --seed/--run-id (except wall-clock event_time).
"""
import argparse
import csv
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

_LOG = sys.stdout
DEFAULT_PROCESSED = os.getenv("PROCESSED_DIR", "data/processed")


def log(msg):
    print(msg, file=_LOG, flush=True)


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def load_orders(path):
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        raise SystemExit(f"{path} is empty; run scripts/run_batch.sh first")
    return rows


def load_thresholds(processed):
    p = os.path.join(processed, "thresholds.json")
    if not os.path.exists(p):
        raise SystemExit(f"{p} not found; run scripts/run_batch.sh first (thresholds are learned from history)")
    return json.load(open(p))


def generate(rows, thr, seed, run_id, limit=None, inject=False, inject_every=40, loop=False, burst_extra=3):
    """Yield (event_without_event_time, anomaly_type_or_None). Pure & deterministic.

    Replaying the same historical order again (loop) yields a NEW event_id: it is a new simulated
    event, not a second real purchase.
    """
    rnd = random.Random(seed)
    emitted, it, inj_i = 0, 0, 0
    while True:
        order = rows[:]
        rnd.shuffle(order)
        for r in order:
            if limit is not None and emitted >= limit:
                return
            emitted += 1
            yield {
                "event_id": f"replay-{run_id}-{it}-{emitted:06d}",
                "order_id": r["order_id"],
                "customer_id": r["customer_id"],
                "customer_unique_id": r["customer_unique_id"],
                "original_order_timestamp": r["original_order_timestamp"],
                "amount_brl": float(r["amount_brl"]),
                "item_count": int(r["item_count"]),
                "category": r["category"],
                "source": "olist_replay",  # replayed historical record (dataset label is in batch_kpis.data_source)
            }, None
            if inject and emitted % inject_every == 0:
                kind = ("high_amount", "high_item_count", "customer_burst")[inj_i % 3]
                inj_i += 1
                tag = f"inject-{run_id}-{inj_i:04d}"
                base = {"original_order_timestamp": None, "category": "synthetic", "source": "synthetic_injection"}
                if kind == "high_amount":
                    yield {**base, "event_id": f"{tag}-amount", "order_id": f"{tag}-order",
                           "customer_id": f"{tag}-cid", "customer_unique_id": f"{tag}-cust",
                           "amount_brl": round(thr["amount_p99"] * rnd.uniform(2.0, 4.0), 2), "item_count": 1}, kind
                elif kind == "high_item_count":
                    yield {**base, "event_id": f"{tag}-items", "order_id": f"{tag}-order",
                           "customer_id": f"{tag}-cid", "customer_unique_id": f"{tag}-cust",
                           "amount_brl": round(thr["amount_p99"] * 0.3, 2),
                           "item_count": int(thr["item_count_p99"]) + rnd.randint(4, 6)}, kind
                else:
                    n = int(thr["burst_n"]) + burst_extra
                    for j in range(n):
                        yield {**base, "event_id": f"{tag}-burst{j:02d}", "order_id": f"{tag}-order{j:02d}",
                               "customer_id": f"{tag}-cid{j:02d}", "customer_unique_id": f"{tag}-cust",
                               "amount_brl": round(thr["amount_p99"] * 0.1, 2), "item_count": 1}, kind
        it += 1
        if not loop:
            return


class StdoutProducer:
    """--stdout mode: write one JSON message per line to stdout (pipe into kafka-console-producer.sh on a cluster where the
    Kafka brokers need IAM authentication, which kafka-python does not speak). Logs go to stderr."""

    def send(self, topic, value, key=None):
        sys.stdout.write((value.decode() if isinstance(value, bytes) else json.dumps(value)) + "\n")

    def flush(self):
        sys.stdout.flush()

    def close(self):
        pass


def make_producer(bootstrap, retries=30):
    from kafka import KafkaProducer
    from kafka.errors import NoBrokersAvailable
    for attempt in range(1, retries + 1):
        try:
            return KafkaProducer(bootstrap_servers=bootstrap, acks="all", retries=5, linger_ms=20,
                                 value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v).encode())
        except NoBrokersAvailable:
            print(f"[producer] broker {bootstrap} not ready ({attempt}/{retries})", flush=True)
            time.sleep(2)
    raise SystemExit(f"Kafka at {bootstrap} unreachable after {retries} attempts")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rate", type=float, default=5.0, help="events/second (default 5)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--limit", type=int, default=None, help="stop after N replayed historical events")
    ap.add_argument("--inject-anomalies", action="store_true", help="add synthetic anomaly events (marked)")
    ap.add_argument("--inject-every", type=int, default=40, help="one injection group per N replay events")
    ap.add_argument("--loop", action="store_true", help="replay again after the file is exhausted")
    ap.add_argument("--run-id", default=None, help="fixed run id => identical event_ids (used for idempotency tests)")
    ap.add_argument("--jitter-seconds", type=float, default=0.0,
                    help="every 10th event gets event_time up to N seconds in the past (out-of-order demo)")
    ap.add_argument("--malformed-every", type=int, default=0, help="send a malformed message every N events (reject-path test)")
    ap.add_argument("--stdout", action="store_true", help="emit messages on stdout instead of connecting to Kafka")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"))
    ap.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "ecommerce.orders"))
    ap.add_argument("--processed-dir", default=DEFAULT_PROCESSED)
    a = ap.parse_args(argv)

    rows = load_orders(os.path.join(a.processed_dir, "replay_orders.csv"))
    thr = load_thresholds(a.processed_dir)
    run_id = a.run_id or datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    prod = StdoutProducer() if a.stdout else make_producer(a.bootstrap)
    if a.stdout:
        global _LOG
        _LOG = sys.stderr
    manifest_path = os.path.join(a.processed_dir, "injected_manifest.jsonl")
    log(f"[producer] SIMULATED live replay of {len(rows)} historical orders; run_id={run_id} seed={a.seed} "
          f"rate={a.rate}/s inject={a.inject_anomalies}")
    rnd = random.Random(a.seed + 1)
    sent = 0
    interval = 1.0 / a.rate if a.rate > 0 else 0
    next_t = time.monotonic()
    try:
        with open(manifest_path, "a") as man:
            for ev, kind in generate(rows, thr, a.seed, run_id, a.limit, a.inject_anomalies, a.inject_every, a.loop):
                now = datetime.now(timezone.utc)
                if a.jitter_seconds and sent % 10 == 9:
                    now = now - timedelta(seconds=rnd.uniform(1, a.jitter_seconds))
                ev["event_time"] = iso(now)
                prod.send(a.topic, key=ev["order_id"].encode(), value=ev)
                if kind:
                    man.write(json.dumps({"event_id": ev["event_id"], "anomaly_type": kind,
                                          "customer_unique_id": ev["customer_unique_id"], "run_id": run_id}) + "\n")
                    man.flush()
                sent += 1
                if a.malformed_every and sent % a.malformed_every == 0:
                    prod.send(a.topic, value=b'{"event_id": "bad-%d", "amount_brl": "not-a-number"' % sent)
                if sent % 100 == 0:
                    log(f"[producer] sent {sent}")
                next_t += interval
                delay = next_t - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
    except KeyboardInterrupt:
        log("[producer] interrupted")
    finally:
        prod.flush()
        prod.close()
    log(f"[producer] done, sent {sent} events")


if __name__ == "__main__":
    sys.exit(main())
