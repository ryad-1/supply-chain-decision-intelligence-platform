
import argparse
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[3]

BRONZE_PATH = (
    PROJECT_ROOT / "data/bronze/streaming/orders_events"
)

CHECKPOINT_PATH = (
    PROJECT_ROOT / "data/checkpoints/bronze/orders_events"
)

KAFKA_SERVER = "kafka:29092"
KAFKA_TOPIC = "orders.events"


def get_header(header_name):

    matching_headers = F.filter(
        F.col("headers"),
        lambda header: header["key"] == F.lit(header_name)
    )

    return (
        F.try_element_at(matching_headers, F.lit(1))
        .getField("value")
        .cast("string")
    )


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
        .appName("SupplyChainBronzeStreaming")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        kafka_df = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVER)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("includeHeaders", "true")
            .option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", 5000)
            .load()
        )

        bronze_df = (
            kafka_df
            .withColumn(
                "_kafka_key",
                F.col("key").cast("string")
            )
            .withColumn(
                "_raw_payload",
                F.col("value").cast("string")
            )
            .withColumn(
                "_source",
                get_header("source")
            )
            .withColumn(
                "_source_file",
                get_header("source.file")
            )
            .withColumn(
                "_ingestion_mode",
                F.lit("streaming")
            )
            .withColumn(
                "_nifi_ingestion_timestamp",
                get_header("ingestion.timestamp")
            )
            .withColumn(
                "_ingestion_timestamp",
                F.current_timestamp()
            )
        )

        writer = (
            bronze_df.writeStream
            .format("delta")
            .outputMode("append")
            .option(
                "checkpointLocation",
                str(CHECKPOINT_PATH)
            )
            .queryName("bronze_orders_events")
        )

        if args.mode == "available-now":

            writer = writer.trigger(availableNow=True)

        else:

            writer = writer.trigger(
                processingTime="10 seconds"
            )

        print("\n===== BRONZE STREAMING STARTED =====")
        print(f"Mode: {args.mode}")
        print(f"Topic: {KAFKA_TOPIC}")
        print(f"Target: {BRONZE_PATH}")
        print(f"Checkpoint: {CHECKPOINT_PATH}")

        query = writer.start(str(BRONZE_PATH))

        query.awaitTermination()

        print("\n===== STREAMING QUERY TERMINATED =====")
        print("Last progress:", query.lastProgress)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
