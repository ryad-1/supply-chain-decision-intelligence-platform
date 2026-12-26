
from pyspark.sql import functions as F


def validate_events(df):

    expected_status = F.create_map(
        F.lit("ORDER_CREATED"), F.lit("created"),
        F.lit("ORDER_APPROVED"), F.lit("approved"),
        F.lit("ORDER_SHIPPED"), F.lit("shipped"),
        F.lit("ORDER_DELIVERED"), F.lit("delivered")
    )

    errors = []

    def add_error(condition, reason):
        errors.append(
            F.when(
                F.coalesce(condition, F.lit(True)),
                F.lit(reason)
            )
        )

    # Source validation
    add_error(
        ~F.col("_source").eqNullSafe(F.lit("olist")),
        "INVALID_HEADER_SOURCE"
    )

    add_error(
        ~F.col("source").eqNullSafe(F.lit("olist")),
        "INVALID_EVENT_SOURCE"
    )

    # JSON validation
    add_error(
        F.col("_corrupt_record").isNotNull(),
        "CORRUPT_JSON"
    )

    # Required fields
    required_columns = [
        "event_id",
        "event_type",
        "order_id",
        "event_time",
        "order_status",
        "schema_version"
    ]

    for column in required_columns:

        add_error(
            F.col(column).isNull(),
            f"MISSING_FIELD:{column}"
        )

    for column in ["event_id", "order_id"]:

        add_error(
            F.trim(F.col(column)) == "",
            f"EMPTY_FIELD:{column}"
        )

    # Schema version
    add_error(
        F.col("schema_version") != 1,
        "UNSUPPORTED_SCHEMA_VERSION"
    )

    # Event type and status consistency
    add_error(
        ~F.col("event_type").isin(
            "ORDER_CREATED",
            "ORDER_APPROVED",
            "ORDER_SHIPPED",
            "ORDER_DELIVERED"
        ),
        "INVALID_EVENT_TYPE"
    )

    add_error(
        F.col("order_status")
        != expected_status[F.col("event_type")],
        "EVENT_STATUS_MISMATCH"
    )

    # Kafka key consistency
    add_error(
        ~F.col("_kafka_key").eqNullSafe(
            F.col("order_id")
        ),
        "KAFKA_KEY_MISMATCH"
    )

    # Event identifier consistency
    add_error(
        F.col("event_id") != F.concat(
            F.col("order_id"),
            F.lit("_"),
            F.col("event_type")
        ),
        "INVALID_EVENT_ID"
    )

    # ORDER_CREATED specific rules
    is_created = (
        F.col("event_type") == "ORDER_CREATED"
    )

    add_error(
        is_created & (
            F.col("customer_id").isNull()
            | (F.trim(F.col("customer_id")) == "")
        ),
        "MISSING_CUSTOMER_ID"
    )

    add_error(
        is_created
        & F.col("estimated_delivery_date").isNull(),
        "INVALID_ESTIMATED_DELIVERY_DATE"
    )

    return df.withColumn(
        "_quality_errors",
        F.filter(
            F.array(*errors),
            lambda error: error.isNotNull()
        )
    )
