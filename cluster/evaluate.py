#!/usr/bin/env python3
"""Evaluate detectors against the DOCUMENTED injected anomalies (synthetic test only).

Ground truth = data/processed/injected_manifest.jsonl written by the producer. There are NO verified fraud labels in
Olist, so precision/recall here describe recovery of synthetic injections, not real-world fraud detection quality.
Also reports the alert rate on unlabelled replayed historical events. Cluster version: reads the HBase serving tables. Run: python cluster/evaluate.py
"""
import json
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "cluster"))
import hbase_store as hs  # noqa: E402

PROCESSED = os.getenv("PROCESSED_DIR", "data/processed")


def prf(tp, fp, fn):
    p = tp / (tp + fp) if tp + fp else None
    r = tp / (tp + fn) if tp + fn else None
    return {"tp": tp, "fp": fp, "fn": fn, "precision": p, "recall": r}


def main():
    manifest = [json.loads(l) for l in open(os.path.join(PROCESSED, "injected_manifest.jsonl"))]
    by_type = defaultdict(set)
    burst_customers = set()
    for m in manifest:
        by_type[m["anomaly_type"]].add(m["event_id"])
        if m["anomaly_type"] == "customer_burst":
            burst_customers.add(m["customer_unique_id"])
    conn = hs.connect(timeout=60000)
    events = {r["event_id"]: r["source"] for r in hs.scan("events", conn, columns=["event_id", "source"], batch_size=5000)}
    alerts = defaultdict(set)
    burst_alerted = set()
    for r in hs.scan("alerts", conn, columns=["event_id", "detector", "customer_unique_id"], batch_size=5000):
        eid, det, cust = r["event_id"], r["detector"], r["customer_unique_id"]
        if det == "customer_burst":
            burst_alerted.add(cust)
        else:
            alerts[det].add(eid)
    n_replay = sum(1 for s in events.values() if s == "olist_replay")
    injected_seen = {t: {e for e in ids if e in events} for t, ids in by_type.items()}
    out = {"events_total": len(events), "olist_replay_events": n_replay,
           "injected_events": {t: len(v) for t, v in injected_seen.items()}, "detectors": {}}
    per_order_pos = injected_seen.get("high_amount", set()) | injected_seen.get("high_item_count", set())
    truth = {"high_amount": injected_seen.get("high_amount", set()),
             "high_item_count": injected_seen.get("high_item_count", set()),
             "kmeans_distance": per_order_pos}  # ML sees only amount/items -> per-order outlier injections
    for det, pos in truth.items():
        a = alerts.get(det, set())
        d = prf(len(a & pos), len(a - pos), len(pos - a))
        replay_alerts = sum(1 for e in a if events.get(e) == "olist_replay")
        d["alerts_on_olist_replay"] = replay_alerts
        d["alert_rate_on_olist_replay"] = replay_alerts / n_replay if n_replay else None
        out["detectors"][det] = d
    d = prf(len(burst_alerted & burst_customers), len(burst_alerted - burst_customers), len(burst_customers - burst_alerted))
    d["note"] = "unit = customer window (burst alert is per customer+window); FP = natural bursts in replay data"
    out["detectors"]["customer_burst"] = d
    os.makedirs(PROCESSED, exist_ok=True)
    json.dump(out, open(os.path.join(PROCESSED, "evaluation.json"), "w"), indent=2)
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
