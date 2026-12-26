from pathlib import Path
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ============================================================
# CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_PATH = (
    PROJECT_ROOT / "data/bronze/streaming/orders_events"
)


# ============================================================
# ARGUMENTS
# ============================================================

parser = argparse.ArgumentParser(
    description="Bronze Streaming Validation"
)

parser.add_argument(
    "--expected-total",
    type=int,
    required=True
)

parser.add_argument(
    "--expected-olist",
    type=int,
    required=True
)

parser.add_argument(
    "--expected-test",
    type=int,
    required=True
)

args = parser.parse_args()


# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("BronzeStreamingValidation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# VALIDATION
# ============================================================

try:

    # ---------- Lecture de la table Bronze ----------

    df = (
        spark.read
        .format("delta")
        .load(str(BRONZE_PATH))
    )

    # ---------- Total des messages ----------

    total = df.count()

    print("\n===== TOTAL MESSAGES =====")
    print("Total:", total)

    # ---------- Schéma ----------

    print("\n===== BRONZE STREAMING SCHEMA =====")
    df.printSchema()

    # ---------- Messages par source ----------

    print("\n===== MESSAGES BY SOURCE =====")

    df.groupBy("_source").count().show()

    # ---------- Messages par partition ----------

    print("\n===== MESSAGES BY PARTITION =====")

    (
        df.groupBy("partition")
        .agg(
            F.count("*").alias("message_count"),
            F.min("offset").alias("min_offset"),
            F.max("offset").alias("max_offset")
        )
        .orderBy("partition")
        .show()
    )

    # ---------- Doublons de positions Kafka ----------

    print("\n===== DUPLICATE KAFKA POSITIONS =====")

    duplicates = (
        df.groupBy("topic", "partition", "offset")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print("Duplicates:", duplicates)

    # ---------- Échantillon d'événements Olist ----------

    print("\n===== OLIST EVENTS SAMPLE =====")

    (
        df.filter(F.col("_source") == "olist")
        .select(
            "_kafka_key",
            "_raw_payload",
            "partition",
            "offset",
            "_nifi_ingestion_timestamp"
        )
        .show(3, truncate=False)
    )

    # ---------- Historique Delta ----------

    print("\n===== DELTA HISTORY =====")

    spark.sql(
        f"DESCRIBE HISTORY delta.`{BRONZE_PATH}`"
    ).select(
        "version",
        "operation",
        "operationMetrics"
    ).show(truncate=False)

    # ---------- Comptages par source ----------

    olist_count = (
        df.filter(F.col("_source") == "olist")
        .count()
    )

    test_count = (
        df.filter(F.col("_source").isNull())
        .count()
    )

    # ---------- Assertions ----------

    assert total == args.expected_total, (
        f"Expected {args.expected_total}, got {total}"
    )

    assert olist_count == args.expected_olist, (
        f"Expected {args.expected_olist}, got {olist_count}"
    )

    assert test_count == args.expected_test, (
        f"Expected {args.expected_test}, got {test_count}"
    )

    assert duplicates == 0, (
        f"Found {duplicates} duplicate Kafka positions"
    )

    print("\n===== ALL BRONZE STREAMING TESTS PASSED =====")


# ============================================================
# CLEANUP
# ============================================================

finally:
    spark.stop()