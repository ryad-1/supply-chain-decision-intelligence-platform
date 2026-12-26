
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[3]

GOLD_PATH = PROJECT_ROOT / "data/gold"

OUTPUT_PATH = GOLD_PATH / "features/delivery_features"


def main():

    spark = (
        SparkSession.builder
        .appName("DeliveryFeatureEngineering")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        orders = spark.read.format("delta").load(
            str(GOLD_PATH / "facts/fact_orders")
        )

        customers = spark.read.format("delta").load(
            str(GOLD_PATH / "dimensions/dim_customer")
        )

        features = (
            orders.join(
                customers.select(
                    "customer_id",
                    "customer_state"
                ),
                "customer_id",
                "left"
            )
            .withColumn(
                "purchase_month",
                F.month("order_purchase_timestamp")
            )
            .withColumn(
                "purchase_day_of_week",
                F.dayofweek("order_purchase_timestamp")
            )
            .withColumn(
                "purchase_hour",
                F.hour("order_purchase_timestamp")
            )
            .withColumn(
                "is_weekend",
                F.col("purchase_day_of_week")
                .isin(1, 7).cast("int")
            )
            .select(
                "order_id",
                "order_purchase_timestamp",
                "order_delivered_customer_date",
                "customer_state",
                "item_count",
                "seller_count",
                "total_product_value",
                "total_freight_value",
                "estimated_delivery_days",
                "purchase_month",
                "purchase_day_of_week",
                "purchase_hour",
                "is_weekend",
                "is_late",
                "delivery_days"
            )
        )

        print("\n===== INITIAL DATASET =====")

        initial_count = features.count()

        print(f"Initial orders: {initial_count}")

        features = (
            features.filter(
                F.col("is_late").isin(0, 1)
                & F.col("delivery_days").isNotNull()
                & (F.col("delivery_days") >= 0)
                & (F.col("estimated_delivery_days") >= 0)
                & (F.col("item_count") > 0)
                & (F.col("seller_count") > 0)
                & (F.col("total_product_value") >= 0)
                & (F.col("total_freight_value") >= 0)
            )
            .fillna({
                "customer_state": "UNKNOWN"
            })
            .withColumn(
                "is_late",
                F.col("is_late").cast("double")
            )
            .withColumn(
                "delivery_days",
                F.col("delivery_days").cast("double")
            )
            .withColumn(
                "total_product_value",
                F.col("total_product_value").cast("double")
            )
            .withColumn(
                "total_freight_value",
                F.col("total_freight_value").cast("double")
            )
            .withColumn(
                "_feature_timestamp",
                F.current_timestamp()
            )
            .persist()
        )

        valid_count = features.count()

        print("\n===== FEATURE DATASET SUMMARY =====")

        print(f"Valid ML rows: {valid_count}")
        print(f"Excluded rows: {initial_count - valid_count}")

        print("\n===== TARGET DISTRIBUTION =====")

        features.groupBy("is_late").count().withColumn(
            "percentage",
            F.round(
                F.col("count") / valid_count * 100,
                2
            )
        ).show()

        print("\n===== DELIVERY TIME STATISTICS =====")

        features.select(
            "delivery_days",
            "estimated_delivery_days"
        ).summary().show()

        features.write.format("delta").mode(
            "overwrite"
        ).option(
            "overwriteSchema", "true"
        ).save(str(OUTPUT_PATH))

        features.unpersist()

        print("\nDELIVERY FEATURES COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
