"""Data tests on the batch outputs: replay file sanity and 'normal events don't look like injected cases'."""
import csv
import json
import os
from collections import Counter

import pytest

P = os.getenv("PROCESSED_DIR", "data/processed")
needs_batch = pytest.mark.skipif(not os.path.exists(f"{P}/replay_orders.csv"), reason="run scripts/run_batch.sh first")


@needs_batch
def test_replay_file_integrity():
    rows = list(csv.DictReader(open(f"{P}/replay_orders.csv")))
    assert rows and len({r["order_id"] for r in rows}) == len(rows)           # one row per order
    assert all(float(r["amount_brl"]) >= 0 and int(r["item_count"]) > 0 for r in rows)
    assert all(r["customer_unique_id"] for r in rows)


@needs_batch
def test_normal_events_cannot_trigger_burst_and_rarely_other_rules():
    rows = list(csv.DictReader(open(f"{P}/replay_orders.csv")))
    thr = json.load(open(f"{P}/thresholds.json"))
    per_customer = Counter(r["customer_unique_id"] for r in rows)
    # Replay order is shuffled, so a natural burst needs > N of one customer's orders inside one 5-min window of the
    # replay. Customers with more than N lifetime orders must therefore be very rare (real Olist: a handful).
    heavy = sum(1 for v in per_customer.values() if v > thr["burst_n"])
    assert heavy / len(per_customer) <= 0.001, f"{heavy} customers exceed burst_n lifetime orders"
    hi_amt = sum(float(r["amount_brl"]) > thr["amount_p99"] for r in rows) / len(rows)
    hi_cnt = sum(int(r["item_count"]) > thr["item_count_p99"] for r in rows) / len(rows)
    assert hi_amt <= 0.0105 and hi_cnt <= 0.02     # P99 by construction => ~1% (documented false-alert floor)
