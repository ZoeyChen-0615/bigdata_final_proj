"""Read-only FastAPI serving layer over the PostgreSQL serving tables. No numbers are fabricated:
every value comes from tables written by the batch and streaming jobs."""
import os
import sys
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common_db import pg_connect  # noqa: E402

app = FastAPI(title="E-commerce analytics API (read-only)", version="1.0")
STALE_AFTER_S = int(os.getenv("STALE_AFTER_SECONDS", "30"))
IDLE_AFTER_S = int(os.getenv("IDLE_AFTER_SECONDS", "30"))
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce.orders")


def query(sql, params=None):
    conn = pg_connect(timeout=3)
    try:
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params or ())
            return [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()


@app.exception_handler(psycopg2.Error)
async def db_error(_, exc):
    return JSONResponse(status_code=503, content={"detail": f"database unavailable: {str(exc).strip()[:200]}"})


def kafka_status():
    try:
        from kafka import KafkaConsumer
        c = KafkaConsumer(bootstrap_servers=BOOTSTRAP, request_timeout_ms=3000, api_version_auto_timeout_ms=3000)
        try:
            return {"reachable": True, "topic_exists": TOPIC in c.topics()}
        finally:
            c.close()
    except Exception as e:  # noqa: BLE001
        return {"reachable": False, "error": str(e)[:200]}


@app.get("/health")
def health():
    out = {"postgres": {"ok": False}, "kafka": kafka_status()}
    try:
        query("SELECT 1")
        out["postgres"] = {"ok": True}
    except Exception as e:  # noqa: BLE001
        out["postgres"] = {"ok": False, "error": str(e).strip()[:200]}
    ok = out["postgres"]["ok"] and out["kafka"]["reachable"]
    out["status"] = "ok" if ok else "degraded"
    return JSONResponse(status_code=200 if ok else 503, content=out)


@app.get("/metrics/historical")
def metrics_historical():
    rows = query("SELECT metric_key, metric_value, computed_at FROM batch_kpis")
    if not rows:
        raise HTTPException(404, "no batch KPIs yet; run scripts/run_batch.sh")
    k = {r["metric_key"]: r["metric_value"] for r in rows}
    src = k.get("data_source", "unknown")
    daily = query("SELECT sale_date, orders, revenue_brl FROM batch_daily_sales ORDER BY sale_date")
    return {
        "provenance": "historical_olist" if src == "olist" else f"historical_{src}",
        "currency": "BRL",
        "is_real_olist_data": src == "olist",
        "kpis": k, "computed_at": max(r["computed_at"] for r in rows), "daily_sales": daily,
        "note": "Historical totals are NOT additive with live replay metrics (replay re-emits the same historical orders).",
    }


@app.get("/metrics/live")
def metrics_live(minutes: int = Query(30, ge=1, le=1440)):
    since = f"now() - make_interval(mins => {int(minutes)})"
    per_minute = query(f"""SELECT window_start, window_end, orders, revenue_brl FROM live_kpi_windows
                           WHERE extract(second from window_start) = 0 AND window_start >= {since}
                           ORDER BY window_start""")
    rolling = query(f"""SELECT window_start, window_end, orders, revenue_brl FROM live_kpi_windows
                        WHERE window_start >= {since} ORDER BY window_start""")
    latest = query("SELECT window_start, window_end, orders, revenue_brl FROM live_kpi_windows ORDER BY window_end DESC LIMIT 1")
    by_source = query(f"""SELECT source, COUNT(*) AS orders, COALESCE(SUM(amount_brl),0) AS revenue_brl
                          FROM live_order_events WHERE event_time >= {since} GROUP BY source ORDER BY source""")
    totals = query("""SELECT COUNT(*) AS events, COALESCE(SUM(amount_brl),0) AS revenue_brl,
                      COALESCE(AVG(amount_brl),0) AS avg_order_value_brl FROM live_order_events""")[0]
    return {
        "provenance": "replayed_historical (simulated live input); source breakdown below",
        "currency": "BRL", "minutes": minutes, "per_minute": per_minute, "rolling_1m_every_10s": rolling,
        "latest_window": latest[0] if latest else None, "by_source": by_source, "totals_since_reset": totals,
    }


@app.get("/sales/categories")
def sales_categories(limit: int = Query(10, ge=1, le=100)):
    return {"provenance": "historical", "currency": "BRL",
            "categories": query("SELECT category, orders, revenue_brl FROM batch_category_sales ORDER BY revenue_brl DESC LIMIT %s", (limit,))}


@app.get("/orders/recent")
def orders_recent(limit: int = Query(50, ge=1, le=500)):
    return {"currency": "BRL", "orders": query("""
        SELECT e.event_id, e.order_id, e.customer_unique_id, e.event_time, e.original_order_timestamp, e.amount_brl,
               e.item_count, e.category, e.source, e.ingested_at,
               EXISTS (SELECT 1 FROM anomaly_alerts a WHERE a.event_id = e.event_id) AS flagged
        FROM live_order_events e ORDER BY e.event_time DESC, e.event_id LIMIT %s""", (limit,))}


@app.get("/alerts/recent")
def alerts_recent(limit: int = Query(50, ge=1, le=500)):
    return {"note": "Anomaly indicators, not confirmed fraud.", "alerts": query("""
        SELECT event_id, detector, score, threshold, reason, event_time, source, customer_unique_id, order_id
        FROM anomaly_alerts ORDER BY event_time DESC, event_id, detector LIMIT %s""", (limit,))}


@app.get("/pipeline/status")
def pipeline_status():
    now = datetime.now(timezone.utc)
    comps = {}
    for r in query("SELECT component, last_seen_at, status, details FROM pipeline_status"):
        age = (now - r["last_seen_at"]).total_seconds()
        eff = r["status"] if age <= STALE_AFTER_S else "stale"
        comps[r["component"]] = {"status": eff, "reported_status": r["status"], "age_seconds": round(age, 1),
                                 "last_seen_at": r["last_seen_at"], "details": r["details"]}
    ev = query("SELECT COUNT(*) AS n, MAX(ingested_at) AS last_ingested, MAX(event_time) AS max_event_time FROM live_order_events")[0]
    idle = None if ev["last_ingested"] is None else round((now - ev["last_ingested"]).total_seconds(), 1)
    rej = query("SELECT COUNT(*) AS n FROM rejected_events")[0]["n"]
    by_src = query("SELECT source, COUNT(*) AS n FROM live_order_events GROUP BY source")
    batch = {r["metric_key"]: r["metric_value"] for r in query("SELECT metric_key, metric_value FROM batch_kpis WHERE metric_key IN ('data_source','computed')")}
    thr = query("SELECT name, value, details FROM anomaly_thresholds ORDER BY name")
    stream = comps.get("spark_streaming", {})
    return {
        "kafka": kafka_status(), "spark_streaming": stream or {"status": "unknown"},
        "event_time_watermark": (stream.get("details") or {}).get("watermark"),
        "processed_events": ev["n"], "rejected_malformed_events": rej, "events_by_source": by_src,
        "last_event_ingested_at": ev["last_ingested"], "max_event_time": ev["max_event_time"],
        "seconds_since_last_event": idle,
        "ingest_activity": ("no_events_yet" if idle is None else "active" if idle <= IDLE_AFTER_S else "idle"),
        "components": comps, "thresholds": thr,
        "provenance": {"historical_dataset": batch.get("data_source", "unknown"),
                       "live_input": "replayed historical orders (source=olist_replay) + marked synthetic injections (source=synthetic_injection)"},
    }
