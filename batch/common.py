"""Shared Spark/Hive setup and dataset discovery for batch + ML jobs."""
import os

from pyspark.sql import SparkSession

APP_ROOT = os.getenv("APP_ROOT", "/app")
WAREHOUSE = os.getenv("WAREHOUSE_DIR", os.path.join(APP_ROOT, "data", "warehouse"))  # may be an hdfs:// URI on the cluster
METASTORE = os.path.join(APP_ROOT, "data", "metastore_db")
PROCESSED = os.getenv("PROCESSED_DIR", os.path.join(APP_ROOT, "data", "processed"))
DB = os.getenv("HIVE_DB", "ecom")

REQUIRED_FILES = {
    "olist_orders_dataset.csv": ["order_id", "customer_id", "order_status", "order_purchase_timestamp"],
    "olist_order_items_dataset.csv": ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"],
    "olist_order_payments_dataset.csv": ["order_id", "payment_sequential", "payment_type", "payment_value"],
    "olist_customers_dataset.csv": ["customer_id", "customer_unique_id", "customer_city", "customer_state"],
    "olist_products_dataset.csv": ["product_id", "product_category_name"],
    "product_category_name_translation.csv": ["product_category_name", "product_category_name_english"],
}


def get_spark(name, hive=True, shuffle_partitions=8):
    b = (SparkSession.builder.appName(name)
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
         .config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC"))
    if hive:
        b = (b.config("spark.sql.warehouse.dir", WAREHOUSE)
             .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                     f"jdbc:derby:;databaseName={METASTORE};create=true")
             .enableHiveSupport())
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def choose_data_dir(root=APP_ROOT):
    """Return (dir, source_label). Real Olist in data/raw wins; else the SYNTHETIC fixture in data/sample."""
    explicit = os.getenv("DATA_DIR")
    cands = [explicit] if explicit else [os.path.join(root, "data", "raw"), os.path.join(root, "data", "sample")]
    for d in cands:
        if d and all(os.path.exists(os.path.join(d, f)) for f in REQUIRED_FILES):
            is_synth = os.path.exists(os.path.join(d, "README.txt")) and "SYNTHETIC" in open(os.path.join(d, "README.txt")).read()
            return d, ("synthetic_fixture" if is_synth else "olist")
    raise SystemExit(
        "No dataset found. Place the Olist CSVs in data/raw/ (see scripts/download_data.sh) "
        "or generate the synthetic fixture: python3 scripts/make_synthetic_fixture.py")
