
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]

TARGET_PATH = (
    PROJECT_ROOT / "data/gold/reconciliation/orders_events_unified"
)

STREAM_PATH = (
    PROJECT_ROOT / "data/silver/streaming/orders_events"
)

CONFLICT_PATH = (
    PROJECT_ROOT / "data/quarantine/reconciliation/event_conflicts"
)


def main():

    spark = (
        SparkSession.builder
        .appName("GoldReconciliationTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        unified = spark.read.format("delta").load(
            str(TARGET_PATH)
        )

        stream = spark.read.format("delta").load(
            str(STREAM_PATH)
        )

        conflicts = spark.read.format("delta").load(
            str(CONFLICT_PATH)
        )

        print("\n===== EVENT COUNTS =====")

        total = unified.count()

        stream_count = stream.count()

        overlap = unified.filter(
            F.col("seen_in_batch")
            & F.col("seen_in_stream")
        ).count()

        stream_only = unified.filter(
            ~F.col("seen_in_batch")
            & F.col("seen_in_stream")
        ).count()

        conflict_count = conflicts.count()

        print(f"Unified events: {total}")
        print(f"Silver stream events: {stream_count}")
        print(f"Reconciled events: {overlap}")
        print(f"Stream-only events: {stream_only}")
        print(f"Conflicts: {conflict_count}")

        assert total == 392856
        assert overlap == stream_count
        assert stream_only == 0
        assert conflict_count == 0

        print("\n===== DUPLICATE CHECK =====")

        duplicates = (
            unified.groupBy("event_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        print(f"Duplicate event IDs: {duplicates}")

        assert duplicates == 0

        print("\n===== STREAM COVERAGE =====")

        missing = (
            stream.select("event_id")
            .join(
                unified.filter("seen_in_stream")
                .select("event_id"),
                "event_id",
                "left_anti"
            )
            .count()
        )

        print(f"Missing streaming events: {missing}")

        assert missing == 0

        print("\n===== EVENT DISTRIBUTION =====")

        unified.groupBy("event_type").count().show()

        print("\n===== DELTA HISTORY =====")

        DeltaTable.forPath(
            spark,
            str(TARGET_PATH)
        ).history(5).select(
            "version",
            "operation",
            "operationMetrics"
        ).show(truncate=False)

        print("\n===== ALL RECONCILIATION TESTS PASSED =====")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
