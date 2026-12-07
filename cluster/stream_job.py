"""Cluster speed layer: MSK Kafka (IAM auth) -> Spark Structured Streaming -> HBase.

Same logic as streaming/stream_job.py (event-time windows, 2-minute watermark, rule + KMeans alerts, malformed-message
rejects); only the source options (MSK IAM) and the sink (idempotent HBase puts) differ.

Delivery semantics: Kafka offsets are checkpointed (HDFS); every sink writes a row whose key is derived ONLY from event data
(event time + event_id / window bounds), so a restarted or fully replayed micro-batch overwrites identical cells
=> effectively-once RESULTS from at-least-once processing. Not transactional exactly-once.
"""
import os
import sys
import time
from datetime import datetime, timezone

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "cluster"))
from ml.scoring import add_features, score  # noqa: E402
import hbase_store as hs  # noqa: E402

BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
TOPIC = os.getenv("KAFKA_TOPIC", "zoeychen_orders")
WATERMARK = os.getenv("WATERMARK", "2 minutes")
KPI_WINDOW, KPI_SLIDE = os.getenv("KPI_WINDOW", "1 minute"), os.getenv("KPI_SLIDE", "10 seconds")
TRIGGER = f"{os.getenv('STREAM_TRIGGER_SECONDS', '5')} seconds"
CKPT = os.getenv("CHECKPOINT_DIR", "hdfs:///user/hadoop/zoeychen_ecom/checkpoints")
MODEL_DIR = os.environ["MODEL_DIR"]
ISO = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"

SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("order_id", T.StringType()),
    T.StructField("customer_id", T.StringType()), T.StructField("customer_unique_id", T.StringType()),
    T.StructField("event_time", T.StringType()), T.StructField("original_order_timestamp", T.StringType()),
    T.StructField("amount_brl", T.DoubleType()), T.StructField("item_count", T.IntegerType()),
    T.StructField("category", T.StringType()), T.StructField("source", T.StringType()),
])


# ---------------------------------------------------------------- HBase sinks (executed inside Spark partitions)
def put_events(it):
    rows = []
    now = datetime.now(timezone.utc).isoformat()
    for r in it:
        rows.append((f"{hs.inv_from_iso(r.ts_iso)}|{r.event_id}",
                     {"event_id": r.event_id, "order_id": r.order_id, "customer_id": r.customer_id,
                      "customer_unique_id": r.customer_unique_id, "event_time": r.ts_iso, "original_order_timestamp": r.orig_iso,
                      "amount_brl": r.amount_brl, "item_count": r.item_count, "category": r.category, "source": r.source,
                      "ingested_at": now}))
    hs.put_rows("events", rows)


def put_alerts(it):
    rows = []
    for r in it:
        rows.append((f"{hs.inv_from_iso(r.key_ts)}|{r.event_id}|{r.detector}",
                     {"event_id": r.event_id, "detector": r.detector, "score": r.score, "threshold": r.threshold,
                      "reason": r.reason, "event_time": r.ts_iso, "source": r.source,
                      "customer_unique_id": r.customer_unique_id, "order_id": r.order_id}))
    hs.put_rows("alerts", rows)


def put_windows(it):
    hs.put_rows("windows", [(f"{r.w_start}|{r.w_end}", {"window_start": r.w_start, "window_end": r.w_end, "orders": r.orders,
                                                         "revenue_brl": round(r.revenue or 0, 2)}) for r in it])


def put_windows_src(it):
    hs.put_rows("windows_src", [(f"{r.w_start}|{r.source}", {"window_start": r.w_start, "source": r.source, "orders": r.orders,
                                                              "revenue_brl": round(r.revenue or 0, 2)}) for r in it])


def put_rejects(it):
    hs.put_rows("rejects", [(hs.md5(r.raw), {"raw_payload": (r.raw or "")[:2000], "reason": r.reason}) for r in it])


# ---------------------------------------------------------------- parsing / validation
def parse(spark):
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("kafka.security.protocol", "SASL_SSL").option("kafka.sasl.mechanism", "AWS_MSK_IAM")
           .option("kafka.sasl.jaas.config", "software.amazon.msk.auth.iam.IAMLoginModule required;")
           .option("kafka.sasl.client.callback.handler.class", "software.amazon.msk.auth.iam.IAMClientCallbackHandler")
           .option("subscribe", TOPIC).option("startingOffsets", "earliest").option("failOnDataLoss", "false").load())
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


def make_events_handler(model):
    def handle(df, batch_id):
        t0 = time.time()
        df = df.dropDuplicates(["event_id"]).persist()
        n = df.count()
        if n:
            thr = hs.load_thresholds()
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
            alerts = (alerts.withColumn("ts_iso", F.date_format("event_ts", ISO)).withColumn("key_ts", F.col("ts_iso")).drop("event_ts"))
            df.withColumn("ts_iso", F.date_format("event_ts", ISO)).withColumn("orig_iso", F.date_format("orig_ts", ISO)) \
              .foreachPartition(put_events)
            alerts.foreachPartition(put_alerts)
        df.unpersist()
        hs.set_status("spark_events_sink", "running", {"last_batch_id": batch_id, "last_batch_rows": n,
                                                       "batch_seconds": round(time.time() - t0, 2)})
    return handle


def handle_windows(df, batch_id):
    df.select(F.date_format(F.col("window.start"), ISO).alias("w_start"), F.date_format(F.col("window.end"), ISO).alias("w_end"),
              "orders", "revenue").foreachPartition(put_windows)


def handle_windows_src(df, batch_id):
    df.select(F.date_format(F.col("window.start"), ISO).alias("w_start"), "source", "orders", "revenue").foreachPartition(put_windows_src)


def make_burst_handler(n_thr):
    def handle(df, batch_id):
        # ONE alert per (customer, window); key uses the window start so repeated updates overwrite the same cell.
        ws = F.date_format(F.col("window.start"), ISO)
        out = (df.where(F.col("orders") > n_thr)
               .select(F.concat_ws("|", F.lit("burst"), "customer_unique_id", F.date_format(F.col("window.start"), "yyyy-MM-dd'T'HH:mm:ss")).alias("event_id"),
                       F.lit("customer_burst").alias("detector"), F.col("orders").cast("double").alias("score"), F.lit(float(n_thr)).alias("threshold"),
                       F.format_string("Customer %s placed %d orders in one %s event-time window (threshold: more than %d)",
                                       F.col("customer_unique_id"), F.col("orders"), F.lit("5-minute"), F.lit(int(n_thr))).alias("reason"),
                       F.date_format(F.col("last_event_ts"), ISO).alias("ts_iso"), ws.alias("key_ts"),
                       F.when(F.array_contains("sources", "synthetic_injection"), "synthetic_injection").otherwise("olist_replay").alias("source"),
                       "customer_unique_id", F.lit(None).cast("string").alias("order_id")))
        out.foreachPartition(put_alerts)
    return handle


def handle_rejects(df, batch_id):
    df.foreachPartition(put_rejects)


def main():
    spark = (SparkSession.builder.appName("zoeychen-ecom-stream").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    hs.ensure_tables()
    thr = hs.load_thresholds()
    for need in ("amount_p99", "item_count_p99", "burst_n", "burst_window_minutes"):
        if need not in thr:
            raise SystemExit(f"threshold '{need}' missing in HBase - run cluster/run_batch.sh first")
    burst_min = int(thr["burst_window_minutes"])
    model = PipelineModel.load(MODEL_DIR)
    print("[stream] KMeans model loaded", flush=True)
    good, bad = parse(spark)
    deduped = good.withWatermark("event_ts", WATERMARK).dropDuplicates(["event_id", "event_ts"])

    q_events = (good.writeStream.foreachBatch(make_events_handler(model)).queryName("events")
                .option("checkpointLocation", f"{CKPT}/events").trigger(processingTime=TRIGGER).start())
    kpi = (deduped.groupBy(F.window("event_ts", KPI_WINDOW, KPI_SLIDE).alias("window"))
           .agg(F.count("*").alias("orders"), F.sum("amount_brl").alias("revenue")))
    q_kpi = (kpi.writeStream.outputMode("update").foreachBatch(handle_windows).queryName("kpi")
             .option("checkpointLocation", f"{CKPT}/kpi").trigger(processingTime=TRIGGER).start())
    src = (deduped.groupBy(F.window("event_ts", "1 minute").alias("window"), "source")
           .agg(F.count("*").alias("orders"), F.sum("amount_brl").alias("revenue")))
    q_src = (src.writeStream.outputMode("update").foreachBatch(handle_windows_src).queryName("by_source")
             .option("checkpointLocation", f"{CKPT}/by_source").trigger(processingTime=TRIGGER).start())
    burst = (deduped.groupBy(F.window("event_ts", f"{burst_min} minutes").alias("window"), "customer_unique_id")
             .agg(F.count("*").alias("orders"), F.max("event_ts").alias("last_event_ts"), F.collect_set("source").alias("sources")))
    q_burst = (burst.writeStream.outputMode("update").foreachBatch(make_burst_handler(thr["burst_n"])).queryName("burst")
               .option("checkpointLocation", f"{CKPT}/burst").trigger(processingTime=TRIGGER).start())
    q_rej = (bad.writeStream.foreachBatch(handle_rejects).queryName("rejects")
             .option("checkpointLocation", f"{CKPT}/rejects").trigger(processingTime=TRIGGER).start())
    print(f"[stream] started: topic={TOPIC} watermark={WATERMARK} kpi_window={KPI_WINDOW}/{KPI_SLIDE} burst_window={burst_min}m", flush=True)

    queries = [q_events, q_kpi, q_src, q_burst, q_rej]
    try:
        while True:
            for q in queries:
                if q.exception() is not None:
                    raise RuntimeError(f"query {q.name} failed: {q.exception()}")
            prog = {q.name: (q.lastProgress or {}) for q in queries}
            wm = (prog["kpi"].get("eventTime") or {}).get("watermark")
            hs.set_status("spark_streaming", "running", {
                "watermark": wm, "watermark_policy": WATERMARK,
                "input_rows_per_second": {k: v.get("inputRowsPerSecond") for k, v in prog.items()},
                "last_batch_id": {k: v.get("batchId") for k, v in prog.items()},
                "heartbeat": datetime.now(timezone.utc).isoformat(), "ml_enabled": True})
            time.sleep(5)
    except BaseException as e:  # noqa: BLE001
        try:
            hs.set_status("spark_streaming", "failed", {"error": str(e)[:500]})
        finally:
            raise


if __name__ == "__main__":
    main()
