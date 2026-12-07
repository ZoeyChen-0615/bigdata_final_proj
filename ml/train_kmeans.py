"""Train VectorAssembler + StandardScaler + KMeans on historical order-level features (train split only),
calibrate an alert threshold from the TRAIN distance distribution, save the pipeline + metrics."""
import json
import os
import sys

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from batch.common import APP_ROOT, WAREHOUSE, get_spark  # noqa: E402
from ml.scoring import add_features, score  # noqa: E402

MODEL_DIR = os.getenv("MODEL_DIR", os.path.join(APP_ROOT, "data", "models", "kmeans_pipeline"))
METRICS = os.path.join(APP_ROOT, "data", "models", "kmeans_metrics.json")
K, SEED, QUANTILE = 4, 42, 0.99


def main():
    spark = get_spark("ecom-ml-train", hive=False, shuffle_partitions=4)
    fo = spark.read.parquet(os.path.join(WAREHOUSE, "parquet", "fact_order"))
    data = fo.where((~F.col("status").isin("canceled", "unavailable")) & (F.col("item_count") > 0)) \
             .select(F.col("item_amount").alias("amount_brl"), "item_count")
    data = add_features(data)
    train, test = data.randomSplit([0.8, 0.2], seed=SEED)
    train.cache()
    pipe = Pipeline(stages=[
        VectorAssembler(inputCols=["log_amount", "item_count_f"], outputCol="features"),
        StandardScaler(inputCol="features", outputCol="scaled", withMean=True, withStd=True),
        KMeans(featuresCol="scaled", predictionCol="cluster", k=K, seed=SEED, maxIter=50),
    ])
    model = pipe.fit(train)  # scaler + kmeans fitted on the training split only
    model.write().overwrite().save(MODEL_DIR)
    loaded = PipelineModel.load(MODEL_DIR)  # prove save/reload works; score with the reloaded model
    tr = score(loaded, train)
    te = score(loaded, test)
    qs = [0.5, 0.9, 0.95, 0.99, 0.999]
    qv = tr.approxQuantile("ml_distance", qs, 0.0)
    thr = tr.approxQuantile("ml_distance", [QUANTILE], 0.0)[0]
    sizes = {int(r["cluster"]): r["count"] for r in tr.groupBy("cluster").count().collect()}
    n_tr, n_te = tr.count(), te.count()
    test_alert_rate = te.where(F.col("ml_distance") > thr).count() / max(1, n_te)
    metrics = {
        "k": K, "seed": SEED, "features": ["log1p(amount_brl)", "item_count"], "train_rows": n_tr, "test_rows": n_te,
        "cluster_sizes_train": sizes,
        "train_distance_quantiles": dict(zip(map(str, qs), qv)),
        "threshold_quantile": QUANTILE, "threshold_sq_distance": thr,
        "heldout_alert_rate": test_alert_rate,
        "note": "Unsupervised outlier indicator on historical (possibly synthetic-fixture) data; not a fraud probability.",
    }
    os.makedirs(os.path.dirname(METRICS), exist_ok=True)
    json.dump(metrics, open(METRICS, "w"), indent=2)
    details = f"P99 of squared distance to nearest centroid on train split (n={n_tr}), k={K}"
    if os.getenv("SERVING_STORE") == "hbase":
        import hbase_store as hs  # cluster/ is on PYTHONPATH
        hs.ensure_tables()
        hs.put_rows("thresholds", [("kmeans_dist_p99", {"value": thr, "details": details})])
    else:
        from common_db import pg_connect
        conn = pg_connect()
        with conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO anomaly_thresholds(name, value, details, computed_at) VALUES ('kmeans_dist_p99', %s, %s, now())
                           ON CONFLICT (name) DO UPDATE SET value=EXCLUDED.value, details=EXCLUDED.details, computed_at=now()""",
                        (thr, details))
        conn.close()
    print("[ml]", json.dumps(metrics, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
