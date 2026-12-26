
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]

spark = (
    SparkSession.builder
    .appName("ReviewsProfiling")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = (
    spark.read.format("delta")
    .load(
        str(PROJECT_ROOT / "data/bronze/batch/order_reviews")
    )
)

print("\n===== REVIEW ID DUPLICATES =====")

duplicate_reviews = (
    df.groupBy("review_id")
    .agg(
        F.count("*").alias("row_count"),
        F.countDistinct("order_id").alias("distinct_orders"),
        F.countDistinct("review_score").alias("distinct_scores")
    )
    .filter(F.col("row_count") > 1)
)

duplicate_reviews.show(10, truncate=False)


print("\n===== DUPLICATE COMPOSITE KEYS =====")

duplicate_composite_keys = (
    df.groupBy("review_id", "order_id")
    .count()
    .filter(F.col("count") > 1)
)

print(
    "Duplicate composite key groups:",
    duplicate_composite_keys.count()
)

duplicate_composite_keys.show(10, truncate=False)


print("\n===== REVIEWS WITH SAME ID AND ORDER =====")

(
    df.join(
        duplicate_composite_keys.select(
            "review_id", "order_id"
        ),
        ["review_id", "order_id"],
        "inner"
    )
    .select(
        "review_id",
        "order_id",
        "review_score",
        "review_creation_date",
        "review_answer_timestamp"
    )
    .orderBy("review_id", "order_id")
    .show(20, truncate=False)
)

spark.stop()
