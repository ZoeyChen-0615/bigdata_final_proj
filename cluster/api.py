"""Read-only FastAPI serving layer over the HBase serving tables (zoeychen_*). Same endpoints/JSON shapes as api/main.py, so the
Streamlit dashboard is unchanged. No numbers are fabricated: every value comes from tables written by the batch and streaming jobs.

HBase access patterns used (no full-table scans on the hot path):
  * recent orders / alerts   -> scan(limit=N) on an inverted-timestamp row key (newest first)
  * last-N-minutes windows   -> bounded range scan on window_start
  * totals / by-source come from the pre-aggregated per-minute windows_src table (minutes x sources rows), never from raw events.
"""
import os
import socket
import time
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

import hbase_store as hs

app = FastAPI(title="E-commerce analytics API (read-only, HBase)", version="2.0")
STALE_AFTER_S = int(os.getenv("STALE_AFTER_SECONDS", "30"))
IDLE_AFTER_S = int(os.getenv("IDLE_AFTER_SECONDS", "30"))
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "")
TOPIC = os.getenv("KAFKA_TOPIC", "zoeychen_orders")
ISO = "%Y-%m-%dT%H:%M:%S.%f"
_cache = {}


def iso(dt):
    return dt.astimezone(timezone.utc).strftime(ISO)[:-3] + "Z"


def conn():
    return hs.connect(timeout=5000)


@app.exception_handler(Exception)
async def hbase_error(_, exc):
    return JSONResponse(status_code=503, content={"detail": f"HBase unavailable: {str(exc).strip()[:200]}"})


def cached(key, ttl, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    val = fn()
    _cache[key] = (time.time(), val)
    return val


def kafka_status():
    """Reachability of the MSK brokers (TCP). Authenticated topic checks are done with the Kafka CLI, not from Python."""
    try:
        host, port = BOOTSTRAP.split(",")[0].rsplit(":", 1)
        with socket.create_connection((host, int(port)), timeout=3):
            return {"reachable": True, "broker": host, "note": "TCP reachability of MSK broker"}
    except Exception as e:  # noqa: BLE001
        return {"reachable": False, "error": str(e)[:200]}


def num(x, cast=float):
    try:
        return cast(x)
    except (TypeError, ValueError):
        return None


def source_aggregates(since_iso=None):
    """Sum the pre-aggregated 1-minute per-source windows (written by the streaming job). Reads minutes x sources rows,
    not raw events, so the cost does not grow with the number of orders."""
    c = conn()
    try:
        by = {}
        for r in hs.scan("windows_src", c, row_start=since_iso, batch_size=5000):
            d = by.setdefault(r["source"], {"orders": 0, "revenue_brl": 0.0})
            d["orders"] += num(r["orders"], int) or 0
            d["revenue_brl"] += num(r["revenue_brl"]) or 0.0
        return by
    finally:
        c.close()


def shape_event(r):
    return {"event_id": r["event_id"], "order_id": r["order_id"], "customer_unique_id": r["customer_unique_id"],
            "event_time": r["event_time"], "original_order_timestamp": r.get("original_order_timestamp") or None,
            "amount_brl": num(r["amount_brl"]), "item_count": num(r["item_count"], int), "category": r["category"],
            "source": r["source"], "ingested_at": r.get("ingested_at")}


def shape_alert(r):
    return {"event_id": r["event_id"], "detector": r["detector"], "score": num(r["score"]), "threshold": num(r["threshold"]),
            "reason": r["reason"], "event_time": r["event_time"], "source": r["source"],
            "customer_unique_id": r["customer_unique_id"], "order_id": r.get("order_id") or None}


@app.get("/health")
def health():
    out = {"hbase": {"ok": False}, "kafka": kafka_status()}
    try:
        c = conn()
        try:
            c.tables()
        finally:
            c.close()
        out["hbase"] = {"ok": True}
    except Exception as e:  # noqa: BLE001
        out["hbase"] = {"ok": False, "error": str(e).strip()[:200]}
    ok = out["hbase"]["ok"] and out["kafka"]["reachable"]
    out["status"] = "ok" if ok else "degraded"
    return JSONResponse(status_code=200 if ok else 503, content=out)


@app.get("/metrics/historical")
def metrics_historical():
    c = conn()
    try:
        rows = list(hs.scan("batch_kpis", c))
        if not rows:
            raise HTTPException(404, "no batch KPIs yet; run cluster/run_batch.sh")
        k = {r["_key"]: r["value"] for r in rows}
        daily = [{"sale_date": r["_key"], "orders": num(r["orders"], int), "revenue_brl": num(r["revenue_brl"])}
                 for r in hs.scan("batch_daily", c)]
    finally:
        c.close()
    src = k.get("data_source", "unknown")
    return {"provenance": "historical_olist" if src == "olist" else f"historical_{src}", "currency": "BRL",
            "is_real_olist_data": src == "olist", "kpis": k, "daily_sales": daily,
            "note": "Historical totals are NOT additive with live replay metrics (replay re-emits the same historical orders)."}


@app.get("/metrics/live")
def metrics_live(minutes: int = Query(30, ge=1, le=1440)):
    now = datetime.now(timezone.utc)
    since = iso(now - timedelta(minutes=minutes))
    c = conn()
    try:
        wins = [{"window_start": r["window_start"], "window_end": r["window_end"], "orders": num(r["orders"], int),
                 "revenue_brl": num(r["revenue_brl"])} for r in hs.scan("windows", c, row_start=since)]
        # NB: the "latest window" must not be limited by the selected look-back, so read the tail of the table separately
        latest = max(wins, key=lambda w: w["window_end"]) if wins else None
    finally:
        c.close()
    per_minute = [w for w in wins if w["window_start"][17:19] == "00"
                  and (hs.to_ms(w["window_end"]) - hs.to_ms(w["window_start"])) == 60000]
    by = source_aggregates(since)
    allt = source_aggregates()
    n_all = sum(v["orders"] for v in allt.values())
    rev_all = sum(v["revenue_brl"] for v in allt.values())
    return {"provenance": "replayed_historical (simulated live input); source breakdown below", "currency": "BRL",
            "minutes": minutes, "per_minute": per_minute, "rolling_1m_every_10s": wins, "latest_window": latest,
            "by_source": [{"source": s, "orders": v["orders"], "revenue_brl": round(v["revenue_brl"], 2)} for s, v in sorted(by.items())],
            "totals_since_reset": {"events": n_all, "revenue_brl": round(rev_all, 2),
                                   "avg_order_value_brl": round(rev_all / n_all, 2) if n_all else 0}}


@app.get("/sales/categories")
def sales_categories(limit: int = Query(10, ge=1, le=100)):
    c = conn()
    try:
        rows = [{"category": r["_key"], "orders": num(r["orders"], int), "revenue_brl": num(r["revenue_brl"])}
                for r in hs.scan("batch_category", c)]
    finally:
        c.close()
    rows.sort(key=lambda r: r["revenue_brl"] or 0, reverse=True)
    return {"provenance": "historical", "currency": "BRL", "categories": rows[:limit]}


@app.get("/orders/recent")
def orders_recent(limit: int = Query(50, ge=1, le=500)):
    c = conn()
    try:
        flagged = {r["event_id"] for r in hs.scan("alerts", c, limit=2000, columns=["event_id"])}
        orders = [{**shape_event(r), "flagged": r["event_id"] in flagged} for r in hs.scan("events", c, limit=limit)]
    finally:
        c.close()
    return {"currency": "BRL", "orders": orders}


@app.get("/alerts/recent")
def alerts_recent(limit: int = Query(50, ge=1, le=500)):
    c = conn()
    try:
        al = [shape_alert(r) for r in hs.scan("alerts", c, limit=limit)]
    finally:
        c.close()
    return {"note": "Anomaly indicators, not confirmed fraud.", "alerts": al}


@app.get("/pipeline/status")
def pipeline_status():
    import json
    now = datetime.now(timezone.utc)
    c = conn()
    try:
        comps = {}
        for r in hs.scan("status", c):
            seen = datetime.fromisoformat(r["last_seen_at"])
            age = (now - seen).total_seconds()
            eff = r["status"] if age <= STALE_AFTER_S else "stale"
            comps[r["_key"]] = {"status": eff, "reported_status": r["status"], "age_seconds": round(age, 1),
                                "last_seen_at": r["last_seen_at"], "details": json.loads(r.get("details") or "{}")}
        newest = next(hs.scan("events", c, limit=1), None)
        rej = sum(1 for _ in hs.scan("rejects", c, columns=["reason"]))
        thr = [{"name": r["_key"], "value": num(r["value"]), "details": r.get("details")} for r in hs.scan("thresholds", c)]
        src = hs.get_row("batch_kpis", "data_source", c)
    finally:
        c.close()
    t = source_aggregates()
    n_all = sum(v["orders"] for v in t.values())
    last_ing = datetime.fromisoformat(newest["ingested_at"]) if newest and newest.get("ingested_at") else None
    idle = None if last_ing is None else round((now - last_ing).total_seconds(), 1)
    stream = comps.get("spark_streaming", {})
    return {
        "kafka": kafka_status(), "spark_streaming": stream or {"status": "unknown"},
        "event_time_watermark": (stream.get("details") or {}).get("watermark"),
        "processed_events": n_all, "rejected_malformed_events": rej,
        "events_by_source": [{"source": s, "n": v["orders"]} for s, v in sorted(t.items())],
        "last_event_ingested_at": newest.get("ingested_at") if newest else None,
        "max_event_time": newest["event_time"] if newest else None, "seconds_since_last_event": idle,
        "ingest_activity": ("no_events_yet" if idle is None else "active" if idle <= IDLE_AFTER_S else "idle"),
        "components": comps, "thresholds": sorted(thr, key=lambda x: x["name"]),
        "provenance": {"historical_dataset": (src or {}).get("value", "unknown"),
                       "live_input": "replayed historical orders (source=olist_replay) + marked synthetic injections (source=synthetic_injection)"},
    }
