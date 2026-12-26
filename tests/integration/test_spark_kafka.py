
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("SupplyChainKafkaTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:

    kafka_df = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", "orders.events")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .option("includeHeaders", "true")
        .load()
    )

    print("\n===== KAFKA SCHEMA =====")

    kafka_df.printSchema()

    print("\n===== TOTAL MESSAGES =====")

    print("Messages:", kafka_df.count())

    print("\n===== MESSAGES BY PARTITION =====")

    (
        kafka_df
        .groupBy("partition")
        .agg(
            F.count("*").alias("message_count"),
            F.min("offset").alias("min_offset"),
            F.max("offset").alias("max_offset")
        )
        .orderBy("partition")
        .show()
    )

    print("\n===== KAFKA MESSAGE SAMPLE =====")

    (
        kafka_df
        .select(
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
            "partition",
            "offset",
            "timestamp"
        )
        .show(5, truncate=False)
    )

    print("\n===== KAFKA HEADERS =====")

    (
        kafka_df
        .filter(F.size("headers") > 0)
        .select(
            F.col("key").cast("string").alias("key"),
            F.explode("headers").alias("header")
        )
        .select(
            "key",
            F.col("header.key").alias("header_name"),
            F.col("header.value").cast("string").alias("header_value")
        )
        .show(8, truncate=False)
    )

    print("\n===== SPARK KAFKA TEST SUCCESSFUL =====")

finally:
    spark.stop()
