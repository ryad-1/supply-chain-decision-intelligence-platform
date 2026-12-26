
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0,
    str(PROJECT_ROOT / "src/processing/silver")
)

from event_parser import parse_events


def main():

    spark = (
        SparkSession.builder
        .appName("EventParserTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        df = spark.read.format("delta").load(
            str(
                PROJECT_ROOT
                / "data/bronze/streaming/orders_events"
            )
        )

        parsed_df = parse_events(df).cache()

        print("\n===== PARSED SCHEMA =====")

        parsed_df.printSchema()

        print("\n===== PARSED EVENTS =====")

        parsed_df.select(
            "event_id",
            "event_type",
            "event_time",
            "order_status",
            "source",
            "schema_version"
        ).show(10, truncate=False)

        print("\n===== EVENTS BY TYPE =====")

        parsed_df.groupBy(
            "event_type"
        ).count().show()

        print("\n===== PARSING STATISTICS =====")

        total = parsed_df.count()

        olist_df = parsed_df.filter(
            F.col("_source") == "olist"
        )

        olist_count = olist_df.count()

        test_count = parsed_df.filter(
            F.col("_source").isNull()
        ).count()

        corrupt_count = parsed_df.filter(
            F.col("_corrupt_record").isNotNull()
        ).count()

        invalid_olist_count = olist_df.filter(

            F.col("event_id").isNull()

            | F.col("event_type").isNull()

            | F.col("event_time").isNull()

            | F.col("order_id").isNull()

            | F.col("_corrupt_record").isNotNull()

        ).count()

        print(f"Total messages: {total}")
        print(f"Olist events: {olist_count}")
        print(f"Test messages: {test_count}")
        print(f"Corrupt JSON records: {corrupt_count}")
        print(f"Invalid Olist parsing: {invalid_olist_count}")

        assert total == olist_count + test_count
        assert olist_count > 0
        # Fixture totals are checked separately by test_bronze_streaming.
        assert parsed_df.filter(F.col("_source") == "olist").filter(
            F.col("source") != "olist"
        ).count() == 0
        assert invalid_olist_count == 0

        parsed_df.unpersist()

        print("\nEVENT PARSER TEST SUCCESSFUL")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
