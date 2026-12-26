
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)


PAYLOAD_SCHEMA = StructType([

    StructField("order_status", StringType(), True),

    StructField("customer_id", StringType(), True),

    StructField(
        "estimated_delivery_date",
        StringType(),
        True
    )

])


EVENT_SCHEMA = StructType([

    StructField("event_id", StringType(), True),

    StructField("event_type", StringType(), True),

    StructField("event_time", StringType(), True),

    StructField("schema_version", IntegerType(), True),

    StructField("source", StringType(), True),

    StructField("order_id", StringType(), True),

    StructField("payload", PAYLOAD_SCHEMA, True),

    StructField("_corrupt_record", StringType(), True)

])
