"""Spark ML KMeans anomaly *indicator*: squared distance to the nearest centroid in standardized feature space.
This is an unsupervised outlier score, NOT a fraud probability."""
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

FEATURES = ["log_amount", "item_count"]


def add_features(df, amount_col="amount_brl", items_col="item_count"):
    return (df.withColumn("log_amount", F.log1p(F.col(amount_col).cast("double")))
              .withColumn("item_count_f", F.col(items_col).cast("double")))


def score(model: PipelineModel, df):
    """Adds columns cluster, ml_distance (squared Euclidean to assigned centroid, scaled space)."""
    centers = [list(map(float, c)) for c in model.stages[-1].clusterCenters()]
    scaled = model.transform(df).withColumn("_s", vector_to_array("scaled"))
    dist_expr = F.lit(None).cast("double")
    for k, c in enumerate(centers):
        d = sum((F.col("_s")[i] - F.lit(v)) ** 2 for i, v in enumerate(c))
        dist_expr = F.when(F.col("cluster") == k, d).otherwise(dist_expr)
    return scaled.withColumn("ml_distance", dist_expr).drop("_s")
