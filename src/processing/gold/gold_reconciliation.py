
import argparse
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[3]

BATCH_PATH = PROJECT_ROOT / "data/silver/batch/orders"

STREAM_PATH = (
    PROJECT_ROOT / "data/silver/streaming/orders_events"
)

TARGET_PATH = (
    PROJECT_ROOT / "data/gold/reconciliation/orders_events_unified"
)

CONFLICT_PATH = (
    PROJECT_ROOT / "data/quarantine/reconciliation/event_conflicts"
)

EVENT_COLUMNS = [
    "event_id",
    "order_id",
    "event_type",
    "event_time",
    "order_status",
    "customer_id",
    "estimated_delivery_date"
]


def build_batch_events(orders):

    event_definitions = [
        (
            "ORDER_CREATED",
            "order_purchase_timestamp",
            "created"
        ),
        (
            "ORDER_APPROVED",
            "order_approved_at",
            "approved"
        ),
        (
            "ORDER_SHIPPED",
            "order_delivered_carrier_date",
            "shipped"
        ),
        (
            "ORDER_DELIVERED",
            "order_delivered_customer_date",
            "delivered"
        )
    ]

    frames = []

    for event_type, timestamp_column, status in event_definitions:

        is_created = event_type == "ORDER_CREATED"

        events = (
            orders.filter(
                F.col(timestamp_column).isNotNull()
            )
            .select(
                F.concat(
                    F.col("order_id"),
                    F.lit("_"),
                    F.lit(event_type)
                ).alias("event_id"),

                "order_id",

                F.lit(event_type).alias("event_type"),

                F.col(timestamp_column).alias("event_time"),

                F.lit(status).alias("order_status"),

                (
                    F.col("customer_id")
                    if is_created
                    else F.lit(None).cast("string")
                ).alias("customer_id"),

                (
                    F.col("order_estimated_delivery_date")
                    if is_created
                    else F.lit(None).cast("timestamp")
                ).alias("estimated_delivery_date")
            )
        )

        frames.append(events)

    result = frames[0]

    for frame in frames[1:]:

        result = result.unionByName(frame)

    return result


def add_event_hash(df):

    return df.withColumn(
        "event_hash",

        F.sha2(
            F.to_json(
                F.struct(*EVENT_COLUMNS),
                {"ignoreNullFields": "false"}
            ),
            256
        )
    )


def merge_events(spark, source):

    target = DeltaTable.forPath(
        spark,
        str(TARGET_PATH)
    )

    (
        target.alias("t")
        .merge(
            source.alias("s"),
            "t.event_id = s.event_id"
        )
        .whenMatchedUpdate(
            condition="""
                t.event_hash = s.event_hash
                AND (
                    (s.seen_in_batch AND NOT t.seen_in_batch)
                    OR
                    (s.seen_in_stream AND NOT t.seen_in_stream)
                )
            """,
            set={
                "seen_in_batch":
                    "t.seen_in_batch OR s.seen_in_batch",

                "seen_in_stream":
                    "t.seen_in_stream OR s.seen_in_stream",

                "_reconciled_at":
                    "current_timestamp()"
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--speed", action="store_true",
                        help="Reuse the batch baseline from a successful full run")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("GoldLambdaReconciliation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        orders = spark.read.format("delta").load(
            str(BATCH_PATH)
        )

        stream = spark.read.format("delta").load(
            str(STREAM_PATH)
        )

        batch_events = (
            add_event_hash(
                build_batch_events(orders)
            )
            .withColumn("seen_in_batch", F.lit(True))
            .withColumn("seen_in_stream", F.lit(False))
            .withColumn(
                "_reconciled_at",
                F.current_timestamp()
            )
            .persist()
        )

        stream_events = (
            add_event_hash(
                stream.select(*EVENT_COLUMNS)
            )
            .withColumn("seen_in_batch", F.lit(False))
            .withColumn("seen_in_stream", F.lit(True))
            .withColumn(
                "_reconciled_at",
                F.current_timestamp()
            )
            .persist()
        )

        print("\n===== SOURCE EVENT COUNTS =====")

        batch_count = "unchanged" if args.speed else batch_events.count()
        stream_count = stream_events.count()

        print(f"Batch events: {batch_count}")
        print(f"Streaming events: {stream_count}")

        print("\n===== INITIALIZING GOLD TARGET =====")

        if not DeltaTable.isDeltaTable(
            spark, str(TARGET_PATH)
        ):
            if args.speed:
                raise RuntimeError("Run the full Lambda pipeline before speed refresh")

            batch_events.write.format("delta").mode(
                "errorifexists"
            ).save(str(TARGET_PATH))

        elif not args.speed:

            # Detect changes to historical events before merge.
            existing = spark.read.format("delta").load(
                str(TARGET_PATH)
            )

            batch_conflicts = (
                batch_events.alias("b")
                .join(
                    existing.alias("t"),
                    "event_id",
                    "inner"
                )
                .filter(
                    F.col("b.event_hash")
                    != F.col("t.event_hash")
                )
                .count()
            )

            if batch_conflicts:

                raise RuntimeError(
                    f"Historical event conflicts: {batch_conflicts}"
                )

            merge_events(spark, batch_events)

        existing = spark.read.format("delta").load(
            str(TARGET_PATH)
        )

        print("\n===== CHECKING STREAM CONFLICTS =====")

        conflicts = (
            stream_events.alias("s")
            .join(
                existing.alias("t"),
                "event_id",
                "inner"
            )
            .filter(
                F.col("s.event_hash")
                != F.col("t.event_hash")
            )
            .select(
                "s.*",

                F.col("t.event_hash")
                .alias("existing_event_hash")
            )
            .withColumn(
                "_quality_error",
                F.lit("RECONCILIATION_CONFLICT")
            )
            .persist()
        )

        conflict_count = conflicts.count()

        print(f"Conflicting events: {conflict_count}")

        conflicts.write.format("delta").mode(
            "overwrite"
        ).option(
            "overwriteSchema", "true"
        ).save(str(CONFLICT_PATH))

        valid_stream = stream_events.join(
            conflicts.select("event_id"),
            "event_id",
            "left_anti"
        )

        print("\n===== MERGING SPEED LAYER =====")

        # Delta may rewrite every matched file even when no flag changes.
        # Conflicting hashes have already been isolated above.
        pending = valid_stream.join(
            existing.filter("seen_in_stream").select("event_id"),
            "event_id", "left_anti"
        ).persist()
        try:
            changes = pending.count()
            print(f"New stream observations: {changes}")
            if changes:
                merge_events(spark, pending)
        finally:
            pending.unpersist()

        unified = spark.read.format("delta").load(
            str(TARGET_PATH)
        )

        print("\n===== RECONCILIATION SUMMARY =====")

        unified.agg(
            F.count("*").alias("total_unique_events"),

            F.sum(
                F.col("seen_in_batch").cast("int")
            ).alias("batch_events"),

            F.sum(
                F.col("seen_in_stream").cast("int")
            ).alias("stream_events"),

            F.sum(
                (
                    F.col("seen_in_batch")
                    & F.col("seen_in_stream")
                ).cast("int")
            ).alias("reconciled_events"),

            F.sum(
                (
                    ~F.col("seen_in_batch")
                    & F.col("seen_in_stream")
                ).cast("int")
            ).alias("stream_only_events")
        ).show(truncate=False)

        unified.groupBy("event_type").count().show()

        conflicts.unpersist()
        batch_events.unpersist()
        stream_events.unpersist()

        print("\nGOLD RECONCILIATION COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
