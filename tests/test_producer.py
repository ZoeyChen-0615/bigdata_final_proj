"""Unit tests for the replay producer's pure event generator (no Kafka needed)."""
from producer.replay_producer import generate

THR = {"amount_p99": 400.0, "item_count_p99": 2.0, "burst_n": 5, "burst_window_minutes": 5, "data_source": "synthetic_fixture"}
ROWS = [{"order_id": f"o{i}", "customer_id": f"c{i}", "customer_unique_id": f"u{i % 7}",
         "original_order_timestamp": "2018-01-01T00:00:00Z", "amount_brl": str(10 + i), "item_count": "1",
         "category": "toys"} for i in range(100)]


def run(**kw):
    return list(generate(ROWS, THR, **{"seed": 1, "run_id": "r", **kw}))


def test_deterministic_for_same_seed_and_run_id():
    assert run(limit=50, inject=True) == run(limit=50, inject=True)
    assert run(limit=50, seed=2) != run(limit=50, seed=1)


def test_unique_event_ids_across_loop_iterations():
    evs = [e for e, _ in run(limit=250, loop=True, inject=True)]  # 250 > 100 rows => replays same orders again
    ids = [e["event_id"] for e in evs]
    assert len(ids) == len(set(ids))
    assert len({e["order_id"] for e in evs if e["source"] == "olist_replay"}) == 100  # same orders, new events


def test_replay_events_keep_provenance():
    for e, kind in run(limit=30):
        assert kind is None and e["source"] == "olist_replay" and e["original_order_timestamp"]


def test_injected_events_are_marked_and_exceed_thresholds():
    evs = run(limit=200, inject=True, inject_every=40, loop=True)
    inj = [(e, k) for e, k in evs if k]
    assert inj and all(e["source"] == "synthetic_injection" and e["event_id"].startswith("inject-") for e, _ in inj)
    kinds = {k for _, k in inj}
    assert kinds == {"high_amount", "high_item_count", "customer_burst"}
    for e, k in inj:
        if k == "high_amount":
            assert e["amount_brl"] > THR["amount_p99"]
        if k == "high_item_count":
            assert e["item_count"] > THR["item_count_p99"] and e["amount_brl"] <= THR["amount_p99"]
    burst = [e for e, k in inj if k == "customer_burst"]
    assert len(burst) % (THR["burst_n"] + 3) == 0 and len({e["customer_unique_id"] for e in burst}) == len(burst) // 8


def test_no_injection_without_flag():
    assert all(k is None for _, k in run(limit=200, inject=False))
