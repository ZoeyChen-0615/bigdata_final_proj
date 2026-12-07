"""Cluster batch layer: Olist CSVs (HDFS) -> order-grain Parquet + Hive external tables/views (Hive metastore, own database)
-> historical KPIs / thresholds / category + daily sales into HBase; replay file for the producer.

Reuses the transformation + data-quality code of batch/etl.py (join-fan-out-safe order grain); only the I/O differs.
Run via cluster/run_batch.sh (spark-submit on YARN).
"""
import json
import os
import sys

from pyspark.sql import SparkSession

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "cluster"))
from batch import etl  # noqa: E402
from batch.common import PROCESSED  # noqa: E402
import hbase_store as hs  # noqa: E402


def main():
    spark = (SparkSession.builder.appName("zoeychen-ecom-batch").enableHiveSupport()
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    d = os.getenv("DATA_DIR", "hdfs:///user/hadoop/zoeychen_ecom/raw")
    source = "olist"
    print(f"[batch] dataset dir={d} source={source} hive_db={etl.DB} warehouse={os.getenv('WAREHOUSE_DIR')}")
    dim_customer, dim_product, fact_order, fact_item, fact_payment, dq = etl.build(spark, d, source)
    etl.write_tables(spark, dim_customer, dim_product, fact_order, fact_item, fact_payment)
    problems = etl.quality_checks(spark, d, dq)
    print("[batch] data quality:", json.dumps(dq, default=str))
    if problems:
        raise SystemExit("data quality checks failed: " + "; ".join(problems))
    kpis, thr, cat, daily = etl.compute_kpis(spark, source, d, dq)

    conn = hs.connect()
    hs.ensure_tables(conn)
    hs.put_rows("batch_kpis", [(k, {"value": v}) for k, v in kpis.items()], conn)
    hs.put_rows("batch_category", [(r["category"], {"orders": r["orders"], "revenue_brl": r["revenue_brl"]}) for r in cat], conn)
    hs.put_rows("batch_daily", [(str(r["sale_date"]), {"orders": r["orders"], "revenue_brl": r["revenue_brl"]}) for r in daily], conn)
    # the KMeans threshold (trained separately) is preserved: only overwrite the rule thresholds here
    hs.put_rows("thresholds", [(k, {"value": v[0], "details": v[1]}) for k, v in thr.items()], conn)
    conn.close()

    os.makedirs(PROCESSED, exist_ok=True)
    json.dump({k_: v[0] for k_, v in thr.items()} | {"data_source": source}, open(os.path.join(PROCESSED, "thresholds.json"), "w"), indent=2)
    n = etl.export_replay(spark)
    print("[batch] KPIs:", json.dumps(kpis, default=str))
    print("[batch] thresholds:", {k: v[0] for k, v in thr.items()})
    print(f"[batch] replay file rows: {n}; HBase tables written: {', '.join(hs.tname(t) for t in ('batch_kpis','batch_category','batch_daily','thresholds'))}")
    spark.stop()


if __name__ == "__main__":
    main()
