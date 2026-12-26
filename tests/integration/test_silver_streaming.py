
import argparse
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--expected-bronze",
        type=int,
        required=True
    )

    parser.add_argument(
        "--expected-silver",
        type=int,
        required=True
    )

    parser.add_argument(
        "--expected-quarantine",
        type=int,
        required=True
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("SilverStreamingTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        bronze = spark.read.format("delta").load(
            str(
                PROJECT_ROOT
                / "data/bronze/streaming/orders_events"
            )
        )

        silver = spark.read.format("delta").load(
            str(
                PROJECT_ROOT
                / "data/silver/streaming/orders_events"
            )
        )

        quarantine = spark.read.format("delta").load(
            str(
                PROJECT_ROOT
                / "data/quarantine/streaming/orders_events"
            )
        )

        bronze_count = bronze.count()
        silver_count = silver.count()
        quarantine_count = quarantine.count()

        print("\n===== ROW COUNTS =====")

        print(f"Bronze: {bronze_count}")
        print(f"Silver: {silver_count}")
        print(f"Quarantine: {quarantine_count}")

        assert bronze_count == args.expected_bronze
        assert silver_count == args.expected_silver
        assert quarantine_count == args.expected_quarantine

        # Check event_id uniqueness
        duplicate_events = (
            silver.groupBy("event_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        print("\n===== DUPLICATE EVENTS =====")
        print(f"Duplicate event IDs: {duplicate_events}")

        assert duplicate_events == 0

        # Check quarantine uniqueness
        duplicate_quarantine = (
            quarantine.groupBy(
                "topic", "partition", "offset"
            )
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        assert duplicate_quarantine == 0

        # Check Silver source
        invalid_sources = silver.filter(
            ~F.col("source").eqNullSafe(F.lit("olist"))
            | ~F.col("_source").eqNullSafe(F.lit("olist"))
        ).count()

        assert invalid_sources == 0

        # Check required fields
        invalid_events = silver.filter(
            F.col("event_id").isNull()
            | F.col("event_time").isNull()
            | F.col("order_id").isNull()
        ).count()

        assert invalid_events == 0

        print("\n===== SILVER EVENTS BY TYPE =====")

        silver.groupBy(
            "event_type"
        ).count().show()

        print("\n===== QUARANTINE ERROR REASONS =====")

        quarantine.select(
            F.explode("_quality_errors").alias("error")
        ).groupBy(
            "error"
        ).count().orderBy(
            F.desc("count")
        ).show(truncate=False)

        # Check that a Kafka position is not
        # present in both Silver and Quarantine
        overlapping_records = (
            silver.join(
                quarantine,
                ["topic", "partition", "offset"],
                "inner"
            ).count()
        )

        assert overlapping_records == 0

        print("\n===== SILVER DELTA HISTORY =====")

        silver_path = (
            PROJECT_ROOT
            / "data/silver/streaming/orders_events"
        )

        spark.sql(
            f"DESCRIBE HISTORY delta.`{silver_path}`"
        ).select(
            "version",
            "operation",
            "operationMetrics"
        ).show(truncate=False)

        print("\n===== ALL SILVER STREAMING TESTS PASSED =====")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
