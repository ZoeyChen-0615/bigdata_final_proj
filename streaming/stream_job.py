"""Spark Structured Streaming speed layer: Kafka -> event-time windows + anomaly detection -> PostgreSQL.

Delivery semantics (be honest): Kafka source offsets are checkpointed, and every sink is an IDEMPOTENT upsert keyed by
event_id / (event_id, detector) / (window_start, window_end). A restarted or replayed micro-batch therefore rewrites
identical rows instead of duplicating them => effectively-once *results* in PostgreSQL (at-least-once processing).
We do not claim transactional end-to-end exactly-once.

Event time vs processing time: windows/watermarks use `event_time` from the payload; `ingested_at` is processing time.
Late data: events older than (max event_time seen - WATERMARK) are dropped from WINDOWED aggregates (KPI + burst), but are
still stored in live_order_events and rule-checked (per-event rules need no window state).
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

import psycopg2.extras
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from pyspark.sql import types as T

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from batch.common import APP_ROOT, get_spark  # noqa: E402
from common_db import pg_connect  # noqa: E402
from ml.scoring import add_features, score  # noqa: E402

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce.orders")
WATERMARK = os.getenv("WATERMARK", "2 minutes")
KPI_WINDOW = os.getenv("KPI_WINDOW", "1 minute")
KPI_SLIDE = os.getenv("KPI_SLIDE", "10 seconds")
TRIGGER = f"{os.getenv('STREAM_TRIGGER_SECONDS', '5')} seconds"
CKPT = os.path.join(APP_ROOT, "data", "checkpoints")
MODEL_DIR = os.path.join(APP_ROOT, "data", "models", "kmeans_pipeline")

SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("order_id", T.StringType()),
    T.StructField("customer_id", T.StringType()), T.StructField("customer_unique_id", T.StringType()),
    T.StructField("event_time", T.StringType()), T.StructField("original_order_timestamp", T.StringType()),
    T.StructField("amount_brl", T.DoubleType()), T.StructField("item_count", T.IntegerType()),
    T.StructField("category", T.StringType()), T.StructField("source", T.StringType()),
])


# ---------------------------------------------------------------- PostgreSQL sinks (idempotent upserts)
def _run(sql, rows, page=500):
    rows = list(rows)
    if not rows:
        return
    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, sql, rows, page_size=page)
    finally:
        conn.close()


def upsert_events(it):
    _run("""INSERT INTO live_order_events(event_id, order_id, customer_id, customer_unique_id, event_time,
              original_order_timestamp, amount_brl, item_count, category, source) VALUES %s
            ON CONFLICT (event_id) DO NOTHING""",
         [(r.event_id, r.order_id, r.customer_id, r.customer_unique_id, r.event_ts, r.orig_ts,
           r.amount_brl, r.item_count, r.category, r.source) for r in it])


def upsert_alerts(it):
    _run("""INSERT INTO anomaly_alerts(event_id, detector, score, threshold, reason, event_time, source,
              customer_unique_id, order_id) VALUES %s
            ON CONFLICT (event_id, detector) DO UPDATE SET score=EXCLUDED.score, threshold=EXCLUDED.threshold,
              reason=EXCLUDED.reason, event_time=EXCLUDED.event_time, source=EXCLUDED.source""",
         [(r.event_id, r.detector, r.score, r.threshold, r.reason, r.event_time, r.source,
           r.customer_unique_id, r.order_id) for r in it])


def upsert_windows(it):
    _run("""INSERT INTO live_kpi_windows(window_start, window_end, orders, revenue_brl) VALUES %s
            ON CONFLICT (window_start, window_end) DO UPDATE SET orders=EXCLUDED.orders,
              revenue_brl=EXCLUDED.revenue_brl, updated_at=now()""",
         [(r.w_start, r.w_end, r.orders, round(r.revenue or 0, 2)) for r in it])


def insert_rejects(it):
    _run("""INSERT INTO rejected_events(raw_payload, reason) VALUES %s
            ON CONFLICT ((md5(raw_payload))) DO NOTHING""", [((r.raw or "")[:2000], r.reason) for r in it])


def set_status(component, status, details):
    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO pipeline_status(component, last_seen_at, status, details) VALUES (%s, now(), %s, %s)
                           ON CONFLICT (component) DO UPDATE SET last_seen_at=now(), status=EXCLUDED.status,
                           details=EXCLUDED.details""", (component, status, json.dumps(details, default=str)))
    finally:
        conn.close()


def load_thresholds():
    conn = pg_connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT name, value FROM anomaly_thresholds")
            t = dict(cur.fetchall())
    finally:
        conn.close()
    for need in ("amount_p99", "item_count_p99", "burst_n", "burst_window_minutes"):
        if need not in t:
            raise SystemExit(f"threshold '{need}' missing in anomaly_thresholds - run scripts/run_batch.sh first")
    return t


# ---------------------------------------------------------------- parsing / validation
def parse(spark):
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", TOPIC).option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false").load())
    msgs = raw.select(F.col("value").cast("string").alias("raw"))
    p = msgs.withColumn("j", F.from_json("raw", SCHEMA)).select("raw", "j.*")
    p = p.withColumn("event_ts", F.to_timestamp("event_time")).withColumn("orig_ts", F.to_timestamp("original_order_timestamp"))
    valid = (F.col("event_id").isNotNull() & F.col("order_id").isNotNull() & F.col("event_ts").isNotNull()
             & F.col("amount_brl").isNotNull() & (F.col("amount_brl") >= 0)
             & F.col("item_count").isNotNull() & (F.col("item_count") > 0) & F.col("source").isNotNull())
    good = p.where(valid).drop("raw", "event_time", "original_order_timestamp")
    reason = (F.when(F.col("event_id").isNull() & F.col("order_id").isNull(), "unparseable_json_or_missing_ids")
              .when(F.col("amount_brl").isNull() | (F.col("amount_brl") < 0), "invalid_amount")
              .when(F.col("item_count").isNull() | (F.col("item_count") <= 0), "invalid_item_count")
              .when(F.col("event_ts").isNull(), "invalid_event_time").otherwise("missing_required_field"))
    bad = p.where(~valid).select("raw", reason.alias("reason"))
    return good, bad


# ---------------------------------------------------------------- per-event rules + ML (foreachBatch)
def make_events_handler(model):
    def handle(df, batch_id):
        t0 = time.time()
        df = df.dropDuplicates(["event_id"]).persist()
        n = df.count()
        if n:
            thr = load_thresholds()
            a_thr, i_thr = float(thr["amount_p99"]), float(thr["item_count_p99"])
            base = ["event_id", "event_ts", "source", "customer_unique_id", "order_id"]
            amt = df.where(F.col("amount_brl") > a_thr).select(
                *base, F.lit("high_amount").alias("detector"), F.col("amount_brl").alias("score"), F.lit(a_thr).alias("threshold"),
                F.format_string("Order amount R$ %.2f exceeds historical P99 threshold R$ %.2f", F.col("amount_brl"), F.lit(a_thr)).alias("reason"))
            itm = df.where(F.col("item_count") > i_thr).select(
                *base, F.lit("high_item_count").alias("detector"), F.col("item_count").cast("double").alias("score"), F.lit(i_thr).alias("threshold"),
                F.format_string("Item count %d exceeds historical P99 threshold %.0f", F.col("item_count"), F.lit(i_thr)).alias("reason"))
            alerts = amt.unionByName(itm)
            if model is not None and "kmeans_dist_p99" in thr:
                k_thr = float(thr["kmeans_dist_p99"])
                ml = score(model, add_features(df)).where(F.col("ml_distance") > k_thr).select(
                    *base, F.lit("kmeans_distance").alias("detector"), F.col("ml_distance").alias("score"), F.lit(k_thr).alias("threshold"),
                    F.format_string("ML outlier indicator: squared distance %.2f to nearest KMeans centroid exceeds training P99 %.2f "
                                    "(unsupervised score, not a fraud probability)", F.col("ml_distance"), F.lit(k_thr)).alias("reason"))
                alerts = alerts.unionByName(ml)
            alerts = alerts.withColumnRenamed("event_ts", "event_time")
            df.foreachPartition(upsert_events)
            alerts.foreachPartition(upsert_alerts)
        df.unpersist()
        set_status("spark_events_sink", "running", {"last_batch_id": batch_id, "last_batch_rows": n,
                                                    "batch_seconds": round(time.time() - t0, 2)})
    return handle


def handle_windows(df, batch_id):
    df.select(F.col("window.start").alias("w_start"), F.col("window.end").alias("w_end"), "orders", "revenue") \
      .foreachPartition(upsert_windows)


def make_burst_handler(n_thr):
    def handle(df, batch_id):
        # Alert granularity: ONE alert per (customer, window). Dedup key = 'burst|<customer>|<window_start>'.
        # The row is upserted again (count/score grows) as more events of the same window arrive.
        out = (df.where(F.col("orders") > n_thr)
               .select(F.concat_ws("|", F.lit("burst"), "customer_unique_id", F.date_format(F.col("window.start"), "yyyy-MM-dd'T'HH:mm:ss")).alias("event_id"),
                       F.lit("customer_burst").alias("detector"), F.col("orders").cast("double").alias("score"), F.lit(float(n_thr)).alias("threshold"),
                       F.format_string("Customer %s placed %d orders in one %s event-time window (threshold: more than %d)",
                                       F.col("customer_unique_id"), F.col("orders"), F.lit("5-minute"), F.lit(int(n_thr))).alias("reason"),
                       F.col("last_event_ts").alias("event_time"),
                       F.when(F.array_contains("sources", "synthetic_injection"), "synthetic_injection").otherwise("olist_replay").alias("source"),
                       "customer_unique_id", F.lit(None).cast("string").alias("order_id")))
        out.foreachPartition(upsert_alerts)
    return handle


def handle_rejects(df, batch_id):
    df.foreachPartition(insert_rejects)


# ---------------------------------------------------------------- main
def main():
    spark = get_spark("ecom-stream", hive=False, shuffle_partitions=4)
    thr = load_thresholds()
    burst_min = int(thr["burst_window_minutes"])
    model = None
    if os.path.exists(MODEL_DIR):
        model = PipelineModel.load(MODEL_DIR)
        print("[stream] KMeans model loaded", flush=True)
    else:
        print("[stream] WARNING: no KMeans model found; ML detector disabled (rules only)", flush=True)
    good, bad = parse(spark)
    deduped = good.withWatermark("event_ts", WATERMARK).dropDuplicates(["event_id", "event_ts"])

    q_events = (good.writeStream.foreachBatch(make_events_handler(model)).queryName("events")
                .option("checkpointLocation", f"{CKPT}/events").trigger(processingTime=TRIGGER).start())
    kpi = (deduped.groupBy(F.window("event_ts", KPI_WINDOW, KPI_SLIDE).alias("window"))
           .agg(F.count("*").alias("orders"), F.sum("amount_brl").alias("revenue")))
    q_kpi = (kpi.writeStream.outputMode("update").foreachBatch(handle_windows).queryName("kpi")
             .option("checkpointLocation", f"{CKPT}/kpi").trigger(processingTime=TRIGGER).start())
    burst = (deduped.groupBy(F.window("event_ts", f"{burst_min} minutes").alias("window"), "customer_unique_id")
             .agg(F.count("*").alias("orders"), F.max("event_ts").alias("last_event_ts"), F.collect_set("source").alias("sources")))
    q_burst = (burst.writeStream.outputMode("update").foreachBatch(make_burst_handler(thr["burst_n"])).queryName("burst")
               .option("checkpointLocation", f"{CKPT}/burst").trigger(processingTime=TRIGGER).start())
    q_rej = (bad.writeStream.foreachBatch(handle_rejects).queryName("rejects")
             .option("checkpointLocation", f"{CKPT}/rejects").trigger(processingTime=TRIGGER).start())
    print(f"[stream] started: watermark={WATERMARK} kpi_window={KPI_WINDOW}/{KPI_SLIDE} burst_window={burst_min}m "
          f"trigger={TRIGGER}", flush=True)

    queries = [q_events, q_kpi, q_burst, q_rej]
    try:
        while True:
            for q in queries:
                if q.exception() is not None:
                    raise RuntimeError(f"query {q.name} failed: {q.exception()}")
            prog = {q.name: (q.lastProgress or {}) for q in queries}
            wm = (prog["kpi"].get("eventTime") or {}).get("watermark")
            set_status("spark_streaming", "running", {
                "watermark": wm, "watermark_policy": WATERMARK,
                "input_rows_per_second": {k: v.get("inputRowsPerSecond") for k, v in prog.items()},
                "last_batch_id": {k: v.get("batchId") for k, v in prog.items()},
                "heartbeat": datetime.now(timezone.utc).isoformat(), "ml_enabled": model is not None})
            time.sleep(5)
    except BaseException as e:  # noqa: BLE001 - report then re-raise so the container exits non-zero
        try:
            set_status("spark_streaming", "failed", {"error": str(e)[:500]})
        finally:
            raise


if __name__ == "__main__":
    main()
