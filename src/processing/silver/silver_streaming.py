
import argparse
import sys
from pathlib import Path

from delta.tables import DeltaTable

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


PROJECT_ROOT = Path(__file__).resolve().parents[3]

sys.path.insert(
    0, str(PROJECT_ROOT / "src/quality")
)

from quality_engine import QualityEngine
from event_parser import parse_events
from event_validation import validate_events


BRONZE_PATH = (
    PROJECT_ROOT
    / "data/bronze/streaming/orders_events"
)

SILVER_PATH = (
    PROJECT_ROOT
    / "data/silver/streaming/orders_events"
)

QUARANTINE_PATH = (
    PROJECT_ROOT
    / "data/quarantine/streaming/orders_events"
)

CHECKPOINT_PATH = (
    PROJECT_ROOT
    / "data/checkpoints/silver/orders_events"
)

QUALITY_PATH = (
    PROJECT_ROOT
    / "config/quality/streaming_expectations.json"
)

REPORT_PATH = (
    PROJECT_ROOT
    / "data/quality_reports/streaming"
)


BUSINESS_COLUMNS = [
    "event_id",
    "event_type",
    "event_time",
    "schema_version",
    "source",
    "order_id",
    "order_status",
    "customer_id",
    "estimated_delivery_date"
]


def merge_insert_only(spark, df, path, condition):

    if not DeltaTable.isDeltaTable(spark, str(path)):

        df.write.format("delta").mode(
            "errorifexists"
        ).save(str(path))

        return

    target = DeltaTable.forPath(
        spark, str(path)
    )

    (
        target.alias("target")
        .merge(df.alias("source"), condition)
        .whenNotMatchedInsertAll()
        .execute()
    )


def process_batch(batch_df, batch_id):

    spark = batch_df.sparkSession

    print(f"\n===== SILVER MICRO-BATCH {batch_id} =====")

    if batch_df.isEmpty():
        return

    cached = []

    def persist(df):
        df.persist()
        cached.append(df)
        return df

    try:

        # 1. Parsing and row validation
        parsed_df = parse_events(batch_df)

        validated_df = persist(
            validate_events(parsed_df)
            .withColumn(
                "_event_hash",
                F.sha2(
                    F.to_json(
                        F.struct(*BUSINESS_COLUMNS),
                        {"ignoreNullFields": "false"}
                    ),
                    256
                )
            )
        )

        total = validated_df.count()

        invalid_df = validated_df.filter(
            F.size("_quality_errors") > 0
        )

        candidates = validated_df.filter(
            F.size("_quality_errors") == 0
        )

        # 2. Detect conflicts inside the micro-batch
        conflicts = (
            candidates.groupBy("event_id")
            .agg(
                F.countDistinct("_event_hash")
                .alias("hash_count")
            )
            .filter(F.col("hash_count") > 1)
            .select("event_id")
        )

        conflicting_df = (
            candidates.join(
                conflicts, "event_id", "inner"
            )
            .withColumn(
                "_quality_errors",
                F.array(
                    F.lit("INTRA_BATCH_EVENT_CONFLICT")
                )
            )
        )

        candidates = candidates.join(
            conflicts, "event_id", "left_anti"
        )

        # 3. Detect conflicts with existing Silver
        if DeltaTable.isDeltaTable(
            spark, str(SILVER_PATH)
        ):

            existing = (
                spark.read.format("delta")
                .load(str(SILVER_PATH))
                .select(
                    "event_id",
                    F.col("_event_hash")
                    .alias("_existing_hash")
                )
            )

            compared = candidates.join(
                existing, "event_id", "left"
            )

            historical_conflicts = (
                compared.filter(
                    F.col("_existing_hash").isNotNull()
                    & (
                        F.col("_event_hash")
                        != F.col("_existing_hash")
                    )
                )
                .drop("_existing_hash")
                .withColumn(
                    "_quality_errors",
                    F.array(
                        F.lit("EXISTING_EVENT_CONFLICT")
                    )
                )
            )

            conflicting_df = conflicting_df.unionByName(
                historical_conflicts
            )

            candidates = (
                compared.filter(
                    F.col("_existing_hash").isNull()
                    | (
                        F.col("_event_hash")
                        == F.col("_existing_hash")
                    )
                )
                .drop("_existing_hash")
            )

        # 4. Deduplicate identical events
        window = (
            Window.partitionBy("event_id")
            .orderBy("topic", "partition", "offset")
        )

        valid_df = persist(
            candidates
            .withColumn(
                "_row_number",
                F.row_number().over(window)
            )
            .filter(F.col("_row_number") == 1)
            .drop("_row_number")
        )

        quarantine_df = persist(
            invalid_df
            .unionByName(conflicting_df)
            .withColumn(
                "_quarantine_timestamp",
                F.current_timestamp()
            )
            .withColumn(
                "_silver_batch_id",
                F.lit(batch_id)
            )
        )

        valid_count = valid_df.count()
        quarantine_count = quarantine_df.count()

        duplicates = (
            total - valid_count - quarantine_count
        )

        assert duplicates >= 0

        # 5. Great Expectations validation
        if valid_count > 0:

            engine = QualityEngine(QUALITY_PATH)

            result = engine.validate(
                valid_df, "orders_events"
            )

            engine.print_report(
                result, "orders_events"
            )

            engine.save_report(
                result,
                REPORT_PATH
                / f"batch_{batch_id}_final.json"
            )

            if not result.success:
                raise RuntimeError(
                    "Silver event quality validation failed"
                )

        # 6. Prepare Silver records
        silver_df = (
            valid_df
            .drop(
                "key",
                "value",
                "headers",
                "_corrupt_record",
                "_quality_errors",
                "_raw_event_time",
                "_raw_estimated_delivery_date"
            )
            .withColumn(
                "_silver_timestamp",
                F.current_timestamp()
            )
            .withColumn(
                "_silver_batch_id",
                F.lit(batch_id)
            )
        )

        # 7. Idempotent Quarantine write
        merge_insert_only(
            spark,
            quarantine_df,
            QUARANTINE_PATH,
            """
            target.topic = source.topic
            AND target.partition = source.partition
            AND target.offset = source.offset
            """
        )

        # 8. Idempotent Silver write
        merge_insert_only(
            spark,
            silver_df,
            SILVER_PATH,
            "target.event_id = source.event_id"
        )

        print("\n===== MICRO-BATCH SUMMARY =====")
        print(f"Batch ID: {batch_id}")
        print(f"Bronze messages: {total}")
        print(f"Valid event candidates: {valid_count}")
        print(f"Quarantine messages: {quarantine_count}")
        print(f"Intra-batch duplicates removed: {duplicates}")
        print("MICRO-BATCH COMPLETED SUCCESSFULLY")

    finally:

        for df in reversed(cached):
            df.unpersist()


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        choices=["available-now", "continuous"],
        default="available-now"
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("SilverStreamingPipeline")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        bronze_stream = (
            spark.readStream.format("delta")
            .load(str(BRONZE_PATH))
        )

        writer = (
            bronze_stream.writeStream
            .foreachBatch(process_batch)
            .outputMode("append")
            .option(
                "checkpointLocation",
                str(CHECKPOINT_PATH)
            )
            .queryName("silver_orders_events")
        )

        if args.mode == "available-now":

            writer = writer.trigger(
                availableNow=True
            )

        else:

            writer = writer.trigger(
                processingTime="10 seconds"
            )

        query = writer.start()

        query.awaitTermination()

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
