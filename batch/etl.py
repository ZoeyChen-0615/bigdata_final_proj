"""Spark batch ETL: Olist CSVs -> validated order-grain Parquet + Hive external tables/views,
historical KPIs + learned anomaly thresholds -> PostgreSQL, replay file for the Kafka producer.

Join-fan-out safety: order_items (N per order) and payments (M per order) are each aggregated to
order grain BEFORE joining to orders. Joining them directly would multiply rows N*M.
"""
import json
import os
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from batch.common import DB, PROCESSED, REQUIRED_FILES, WAREHOUSE, choose_data_dir, get_spark  # noqa: E402

EXCLUDED_STATUSES = ("canceled", "unavailable")
BURST_N, BURST_WINDOW_MIN = 5, 5
AMOUNT_QUANTILE, ITEM_QUANTILE = 0.99, 0.99


def read_validated(spark, d):
    dfs = {}
    for fname, cols in REQUIRED_FILES.items():
        df = spark.read.option("header", True).option("multiLine", False).csv(os.path.join(d, fname))
        missing = [c for c in cols if c not in df.columns]
        if missing:
            raise SystemExit(f"{fname}: missing required columns {missing}")
        dfs[fname] = df
    return dfs


def build(spark, d, source):
    raw = read_validated(spark, d)
    orders = raw["olist_orders_dataset.csv"].dropDuplicates(["order_id"])
    customers = raw["olist_customers_dataset.csv"].dropDuplicates(["customer_id"])
    items = raw["olist_order_items_dataset.csv"]
    pays = raw["olist_order_payments_dataset.csv"]
    prods = raw["olist_products_dataset.csv"].dropDuplicates(["product_id"])
    trans = raw["product_category_name_translation.csv"].dropDuplicates(["product_category_name"])

    # ---- referential integrity -------------------------------------------------
    dq = {}
    dq["orders_without_customer"] = orders.join(customers, "customer_id", "left_anti").count()
    dq["items_orphan_orders"] = items.join(orders, "order_id", "left_anti").count()
    dq["payments_orphan_orders"] = pays.join(orders, "order_id", "left_anti").count()
    if dq["orders_without_customer"] > 0:
        raise SystemExit(f"integrity violation: {dq['orders_without_customer']} orders reference unknown customers")
    # orphan items/payments are dropped (and counted) rather than silently kept
    items = items.join(orders.select("order_id"), "order_id", "left_semi")
    pays = pays.join(orders.select("order_id"), "order_id", "left_semi")

    # ---- dimensions / item + payment facts ------------------------------------
    dim_customer = customers.select("customer_id", "customer_unique_id", "customer_city", "customer_state")
    dim_product = (prods.join(trans, "product_category_name", "left")
                   .select("product_id",
                           F.coalesce(F.col("product_category_name_english"),
                                      F.when(F.col("product_category_name") != "", F.col("product_category_name")),
                                      F.lit("unknown")).alias("category_name"),
                           F.col("product_category_name").alias("category_name_pt")))
    fact_item = items.select(
        "order_id", F.col("order_item_id").cast("int"), "product_id", "seller_id",
        F.col("price").cast("double"), F.col("freight_value").cast("double"))
    fact_payment = pays.select(
        "order_id", F.col("payment_sequential").cast("int"), "payment_type", F.col("payment_value").cast("double"))

    # ---- order grain: pre-aggregate each many-side separately -----------------
    item_agg = fact_item.groupBy("order_id").agg(
        F.round(F.sum("price"), 2).alias("item_amount"),
        F.round(F.sum("freight_value"), 2).alias("freight_amount"),
        F.count("*").alias("item_count"))
    pay_agg = fact_payment.groupBy("order_id").agg(
        F.round(F.sum("payment_value"), 2).alias("payment_amount"),
        F.count("*").alias("payment_count"))
    ts = F.to_timestamp("order_purchase_timestamp")
    fact_order = (orders.join(item_agg, "order_id", "left").join(pay_agg, "order_id", "left")
                  .select("order_id", "customer_id", ts.alias("purchase_ts"),
                          F.col("order_status").alias("status"),
                          F.coalesce("item_amount", F.lit(0.0)).alias("item_amount"),
                          F.coalesce("freight_amount", F.lit(0.0)).alias("freight_amount"),
                          F.coalesce("payment_amount", F.lit(0.0)).alias("payment_amount"),
                          F.coalesce("item_count", F.lit(0)).cast("int").alias("item_count"),
                          F.coalesce("payment_count", F.lit(0)).cast("int").alias("payment_count"),
                          F.lit(source).alias("source"))
                  .withColumn("purchase_year", F.year("purchase_ts"))
                  .withColumn("purchase_month", F.month("purchase_ts")))
    return dim_customer, dim_product, fact_order, fact_item, fact_payment, dq


def write_tables(spark, dim_customer, dim_product, fact_order, fact_item, fact_payment):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    spark.sql(f"USE {DB}")
    spec = [("dim_customer", dim_customer, None), ("dim_product", dim_product, None),
            ("fact_order", fact_order, ["purchase_year", "purchase_month"]),
            ("fact_order_item", fact_item.join(fact_order.select("order_id", "purchase_year", "purchase_month"), "order_id"),
             ["purchase_year", "purchase_month"]),
            ("fact_payment", fact_payment, None)]
    for name, df, parts in spec:
        path = os.path.join(WAREHOUSE, "parquet", name)
        spark.sql(f"DROP TABLE IF EXISTS {DB}.{name}")  # external: data files are rewritten below
        w = df.write.mode("overwrite").format("parquet").option("path", path)
        if parts:
            w = w.partitionBy(*parts)
        w.saveAsTable(f"{DB}.{name}")
    views = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sql", "hive_views.sql")).read()
    views = "\n".join(l for l in views.splitlines() if not l.strip().startswith("--"))
    for stmt in [s.strip() for s in views.split(";") if "CREATE" in s]:
        spark.sql(stmt)


def quality_checks(spark, d, dq):
    """Independent reconciliation of Parquet-backed tables vs raw CSV control totals."""
    raw_orders = spark.read.option("header", True).csv(os.path.join(d, "olist_orders_dataset.csv")).dropDuplicates(["order_id"]).count()
    raw_price = spark.read.option("header", True).csv(os.path.join(d, "olist_order_items_dataset.csv")) \
        .agg(F.round(F.sum(F.col("price").cast("double")), 2)).first()[0]
    raw_pay = spark.read.option("header", True).csv(os.path.join(d, "olist_order_payments_dataset.csv")) \
        .agg(F.round(F.sum(F.col("payment_value").cast("double")), 2)).first()[0]
    fo = spark.table(f"{DB}.fact_order")
    tot = fo.agg(F.count("*").alias("n"), F.countDistinct("order_id").alias("nd"),
                 F.round(F.sum("item_amount"), 2).alias("price"), F.round(F.sum("payment_amount"), 2).alias("pay")).first()
    dq.update(raw_orders=raw_orders, fact_order_rows=tot["n"], fact_order_distinct=tot["nd"],
              raw_item_price_total=raw_price, fact_item_amount_total=tot["price"],
              raw_payment_total=raw_pay, fact_payment_amount_total=tot["pay"])
    problems = []
    if tot["n"] != raw_orders or tot["nd"] != raw_orders:
        problems.append("fact_order row count != distinct orders (join fan-out?)")
    if abs((raw_price or 0) - (tot["price"] or 0)) > 0.05 * max(1, dq["items_orphan_orders"]):
        problems.append("item price control total mismatch")
    if abs((raw_pay or 0) - (tot["pay"] or 0)) > 0.05 * max(1, dq["payments_orphan_orders"]):
        problems.append("payment control total mismatch")
    dq["status"] = "PASS" if not problems else "FAIL: " + "; ".join(problems)
    return problems


def compute_kpis(spark, source, d, dq):
    """Pure Spark/Hive computation of KPIs, thresholds, category and daily sales (no serving-store writes)."""
    spark.sql(f"USE {DB}")
    k = spark.sql("""
        SELECT COUNT(*) AS total_orders,
               SUM(CASE WHEN status NOT IN ('canceled','unavailable') AND item_count > 0 THEN 1 ELSE 0 END) AS eligible_orders,
               SUM(CASE WHEN status IN ('canceled','unavailable') THEN 1 ELSE 0 END) AS excluded_orders,
               ROUND(SUM(CASE WHEN status NOT IN ('canceled','unavailable') AND item_count > 0 THEN item_amount ELSE 0 END), 2) AS revenue,
               ROUND(SUM(CASE WHEN status NOT IN ('canceled','unavailable') AND item_count > 0 THEN freight_amount ELSE 0 END), 2) AS freight,
               MIN(purchase_ts) AS first_ts, MAX(purchase_ts) AS last_ts
        FROM fact_order""").first()
    n_cust = spark.sql("SELECT COUNT(*) FROM vw_customer_history").first()[0]
    aov = round(k["revenue"] / k["eligible_orders"], 2) if k["eligible_orders"] else 0
    elig = spark.table(f"{DB}.fact_order").where(
        (~F.col("status").isin(*EXCLUDED_STATUSES)) & (F.col("item_count") > 0))
    amount_p = elig.approxQuantile("item_amount", [AMOUNT_QUANTILE], 0.0)[0]
    item_p = elig.approxQuantile("item_count", [ITEM_QUANTILE], 0.0)[0]
    n_elig = k["eligible_orders"]
    kpis = {
        "data_source": source, "total_orders": k["total_orders"], "eligible_orders": n_elig,
        "excluded_orders": k["excluded_orders"], "revenue_brl": k["revenue"], "freight_brl": k["freight"],
        "avg_order_value_brl": aov, "distinct_customers": n_cust,
        "first_purchase": str(k["first_ts"]), "last_purchase": str(k["last_ts"]),
        "revenue_definition": "SUM(item price) in BRL, excl. freight, orders with status not canceled/unavailable and >=1 item",
        "dq_status": dq["status"],
    }
    thresholds = {
        "amount_p99": (amount_p, f"P{AMOUNT_QUANTILE*100:g} of item_amount, n={n_elig} eligible historical orders ({source})"),
        "item_count_p99": (item_p, f"P{ITEM_QUANTILE*100:g} of item_count, n={n_elig} ({source})"),
        "burst_n": (BURST_N, "orders per customer_unique_id per tumbling event-time window; alert when count > N"),
        "burst_window_minutes": (BURST_WINDOW_MIN, "window length in minutes"),
    }
    cat = spark.sql("SELECT category, orders, revenue_brl FROM vw_category_sales ORDER BY revenue_brl DESC").collect()
    daily = spark.sql("SELECT sale_date, orders, revenue_brl FROM vw_daily_sales ORDER BY sale_date").collect()
    return kpis, thresholds, cat, daily


def export_kpis_and_thresholds(spark, source, d, dq):
    """Docker/PostgreSQL serving store variant."""
    from common_db import pg_connect
    kpis, thresholds, cat, daily = compute_kpis(spark, source, d, dq)
    conn = pg_connect()
    with conn, conn.cursor() as cur:
        for key, val in kpis.items():
            cur.execute("""INSERT INTO batch_kpis(metric_key, metric_value, computed_at) VALUES (%s,%s,now())
                           ON CONFLICT (metric_key) DO UPDATE SET metric_value=EXCLUDED.metric_value, computed_at=now()""",
                        (key, str(val)))
        cur.execute("TRUNCATE batch_category_sales")
        cur.executemany("INSERT INTO batch_category_sales(category, orders, revenue_brl) VALUES (%s,%s,%s)",
                        [(r["category"], r["orders"], r["revenue_brl"]) for r in cat])
        cur.execute("TRUNCATE batch_daily_sales")
        cur.executemany("INSERT INTO batch_daily_sales(sale_date, orders, revenue_brl) VALUES (%s,%s,%s)",
                        [(r["sale_date"], r["orders"], r["revenue_brl"]) for r in daily])
        for name, (val, det) in thresholds.items():
            cur.execute("""INSERT INTO anomaly_thresholds(name, value, details, computed_at) VALUES (%s,%s,%s,now())
                           ON CONFLICT (name) DO UPDATE SET value=EXCLUDED.value, details=EXCLUDED.details, computed_at=now()""",
                        (name, float(val), det))
    conn.close()

    os.makedirs(PROCESSED, exist_ok=True)
    with open(os.path.join(PROCESSED, "thresholds.json"), "w") as f:
        json.dump({k_: v[0] for k_, v in thresholds.items()} | {"data_source": source}, f, indent=2)
    return kpis, thresholds


def export_replay(spark):
    """Orders the producer will replay: eligible orders only, with main category and unique customer id."""
    spark.sql(f"USE {DB}")
    main_cat = (spark.table("fact_order_item").join(spark.table("dim_product"), "product_id", "left")
                .withColumn("rn", F.row_number().over(Window.partitionBy("order_id").orderBy(F.col("price").desc(), "order_item_id")))
                .where("rn = 1").select("order_id", F.coalesce("category_name", F.lit("unknown")).alias("category")))
    rp = (spark.table("fact_order").where((~F.col("status").isin(*EXCLUDED_STATUSES)) & (F.col("item_count") > 0))
          .join(spark.table("dim_customer"), "customer_id").join(main_cat, "order_id", "left")
          .select("order_id", "customer_id", "customer_unique_id",
                  F.date_format("purchase_ts", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("original_order_timestamp"),
                  F.col("item_amount").alias("amount_brl"), "item_count", F.coalesce("category", F.lit("unknown")).alias("category"))
          .orderBy("order_id"))
    pdf = rp.toPandas()  # bounded (<= ~100k rows), batch-side export; not a stream collect
    os.makedirs(PROCESSED, exist_ok=True)
    pdf.to_csv(os.path.join(PROCESSED, "replay_orders.csv"), index=False)
    return len(pdf)


def main():
    spark = get_spark("ecom-batch-etl")
    d, source = choose_data_dir()
    print(f"[batch] dataset dir={d} source={source}")
    if source == "synthetic_fixture":
        print("[batch] WARNING: using the SYNTHETIC fixture, not Olist data. Results are labelled accordingly.")
    dim_customer, dim_product, fact_order, fact_item, fact_payment, dq = build(spark, d, source)
    write_tables(spark, dim_customer, dim_product, fact_order, fact_item, fact_payment)
    problems = quality_checks(spark, d, dq)
    print("[batch] data quality:", json.dumps(dq, default=str))
    if problems:
        raise SystemExit("data quality checks failed: " + "; ".join(problems))
    kpis, thr = export_kpis_and_thresholds(spark, source, d, dq)
    n = export_replay(spark)
    print("[batch] KPIs:", json.dumps(kpis, default=str))
    print("[batch] thresholds:", {k: v[0] for k, v in thr.items()})
    print(f"[batch] replay file rows: {n}")
    spark.stop()


if __name__ == "__main__":
    main()
