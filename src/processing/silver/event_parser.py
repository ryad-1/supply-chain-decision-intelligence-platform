
from pyspark.sql import functions as F

from event_schema import EVENT_SCHEMA


def parse_events(df):

    # Parse raw JSON
    parsed_df = df.withColumn(
        "_event",
        F.from_json(
            F.col("_raw_payload"),
            EVENT_SCHEMA,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record"
            }
        )
    )

    # Extract event fields
    parsed_df = parsed_df.select(

        "*",

        F.col("_event.event_id").alias("event_id"),

        F.col("_event.event_type").alias("event_type"),

        F.col("_event.event_time").alias("_raw_event_time"),

        F.col("_event.schema_version").alias("schema_version"),

        F.col("_event.source").alias("source"),

        F.col("_event.order_id").alias("order_id"),

        F.col("_event.payload.order_status").alias("order_status"),

        F.col("_event.payload.customer_id").alias("customer_id"),

        F.col(
            "_event.payload.estimated_delivery_date"
        ).alias("_raw_estimated_delivery_date"),

        F.col("_event._corrupt_record").alias("_corrupt_record")

    )

    # Convert dates
    parsed_df = (
        parsed_df
        .withColumn(
            "event_time",
            F.try_to_timestamp(
                F.col("_raw_event_time")
            )
        )
        .withColumn(
            "estimated_delivery_date",
            F.try_to_timestamp(
                F.col("_raw_estimated_delivery_date")
            )
        )
    )

    # Normalize business values
    parsed_df = (
        parsed_df
        .withColumn(
            "event_type",
            F.upper(F.trim(F.col("event_type")))
        )
        .withColumn(
            "order_status",
            F.lower(F.trim(F.col("order_status")))
        )
        .withColumn(
            "source",
            F.lower(F.trim(F.col("source")))
        )
    )

    return parsed_df.drop("_event")
