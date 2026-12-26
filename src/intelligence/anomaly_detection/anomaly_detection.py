
import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


ROOT = Path(__file__).resolve().parents[3]

SOURCE = ROOT / "data/silver/streaming/orders_events"

TARGET = ROOT / "data/gold/intelligence/detected_anomalies"

METRICS = ROOT / "data/gold/intelligence/stream_metrics"

CHECKPOINT = ROOT / "data/checkpoints/intelligence/anomalies"

CONFIG = ROOT / "config/business_rules/anomaly_detection.json"


def process_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession

    with open(CONFIG, encoding="utf-8") as file:
        config = json.load(file)

    # Recompute from the validated streaming snapshot.
    events = spark.read.format("delta").load(str(SOURCE))

    created = events.filter(
        F.col("event_type") == "ORDER_CREATED"
    )

    duration = f"{config['window_minutes']} minutes"

    counts = created.groupBy(
        F.window("event_time", duration)
    ).count().select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("count").alias("event_count")
    )

    history = Window.orderBy(
        "window_start"
    ).rowsBetween(
        -config["baseline_windows"], -1
    )

    metrics = (
        counts
        .withColumn(
            "baseline_count",
            F.count("event_count").over(history)
        )
        .withColumn(
            "baseline_mean",
            F.avg("event_count").over(history)
        )
        .withColumn(
            "baseline_stddev",
            F.stddev_samp("event_count").over(history)
        )
        .withColumn(
            "z_score",
            F.when(
                F.col("baseline_count")
                >= config["minimum_baseline_windows"],
                (
                    F.col("event_count")
                    - F.col("baseline_mean")
                ) / F.greatest(
                    F.col("baseline_stddev"),
                    F.lit(config["minimum_stddev"])
                )
            )
        )
        .withColumn(
            "is_anomaly",
            F.coalesce(
                (
                    F.col("event_count")
                    >= config["minimum_event_count"]
                )
                & (
                    F.col("z_score")
                    >= config["z_score_threshold"]
                ),
                F.lit(False)
            )
        )
        .withColumn(
            "anomaly_type",
            F.when(
                F.col("is_anomaly"),
                "ORDER_VOLUME_SPIKE"
            )
        )
        .withColumn(
            "anomaly_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("window_start").cast("string"),
                    F.lit("ORDER_VOLUME_SPIKE")
                ),
                256
            )
        )
        .withColumn(
            "_detected_at",
            F.current_timestamp()
        )
        .withColumn(
            "_batch_id",
            F.lit(batch_id)
        )
        .persist()
    )

    anomalies = metrics.filter("is_anomaly")

    metrics.write.format("delta").mode(
        "overwrite"
    ).option(
        "overwriteSchema", "true"
    ).save(str(METRICS))

    anomalies.write.format("delta").mode(
        "overwrite"
    ).option(
        "overwriteSchema", "true"
    ).save(str(TARGET))

    print("\n===== ANOMALY DETECTION SUMMARY =====")

    print(f"Micro-batch: {batch_id}")
    print(f"Windows analyzed: {metrics.count()}")
    print(f"Detected anomalies: {anomalies.count()}")

    anomalies.select(
        "window_start",
        "event_count",
        "baseline_mean",
        "z_score",
        "anomaly_type"
    ).show(truncate=False)

    metrics.unpersist()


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
        .appName("StreamingAnomalyDetection")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        events = spark.readStream.format("delta").load(
            str(SOURCE)
        )

        writer = (
            events.writeStream
            .foreachBatch(process_batch)
            .outputMode("append")
            .option("checkpointLocation", str(CHECKPOINT))
            .queryName("anomaly_detection")
        )

        if args.mode == "available-now":

            writer = writer.trigger(availableNow=True)

        else:

            writer = writer.trigger(
                processingTime="30 seconds"
            )

        query = writer.start()

        query.awaitTermination()

        print("\nANOMALY DETECTION COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
