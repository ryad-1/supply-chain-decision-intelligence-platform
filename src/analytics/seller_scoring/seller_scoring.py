
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[3]

GOLD = ROOT / "data/gold"

CONFIG = (
    ROOT / "config/business_rules/seller_scoring.json"
)


def main():

    spark = (
        SparkSession.builder
        .appName("SellerScoring")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        with open(CONFIG, encoding="utf-8") as file:
            config = json.load(file)

        weights = config["weights"]
        thresholds = config["thresholds"]

        assert abs(sum(weights.values()) - 1) < 1e-9

        orders = spark.read.format("delta").load(
            str(GOLD / "facts/fact_orders")
        )

        items = spark.read.format("delta").load(
            str(GOLD / "facts/fact_order_items")
        )

        sellers = spark.read.format("delta").load(
            str(GOLD / "dimensions/dim_seller")
        )

        # One row per seller and order.
        seller_orders = (
            items.groupBy("seller_id", "order_id")
            .agg(
                F.count("*").alias("item_count"),

                F.sum("price")
                .alias("product_value"),

                F.sum("freight_value")
                .alias("freight_value")
            )
            .join(
                orders.select(
                    "order_id",
                    "is_delivered",
                    "is_canceled",
                    "is_late",
                    "delivery_days",
                    "seller_preparation_days",
                    "average_review_score",
                    "seller_count"
                ),
                "order_id",
                "inner"
            )
        )

        seller_orders = seller_orders.withColumn(
            "valid_preparation_days",

            F.when(
                F.col("seller_preparation_days") >= 0,
                F.col("seller_preparation_days")
            )
        )

        metrics = seller_orders.groupBy(
            "seller_id"
        ).agg(

            F.count("*").alias("total_orders"),

            F.sum("item_count").alias("total_items"),

            F.sum("product_value")
            .alias("total_product_value"),

            F.sum("freight_value")
            .alias("total_freight_value"),

            F.sum("is_delivered")
            .alias("delivered_orders"),

            F.sum("is_canceled")
            .alias("canceled_orders"),

            F.count("is_late")
            .alias("evaluable_deliveries"),

            F.sum("is_late")
            .alias("late_orders"),

            F.avg("is_late")
            .alias("late_rate"),

            F.avg("is_delivered")
            .alias("delivery_rate"),

            F.avg("delivery_days")
            .alias("avg_delivery_days"),

            F.avg("average_review_score")
            .alias("avg_review_score"),

            F.count("average_review_score")
            .alias("review_observations"),

            F.avg("valid_preparation_days")
            .alias("avg_preparation_days"),

            F.count("valid_preparation_days")
            .alias("preparation_observations"),

            F.sum(
                (F.col("seller_count") > 1).cast("int")
            ).alias("multi_seller_orders")
        )

        target = config["preparation_target_days"]
        maximum = config["preparation_max_days"]

        scores = (
            sellers.join(
                metrics,
                "seller_id",
                "left"
            )
            .fillna({
                "total_orders": 0,
                "total_items": 0,
                "evaluable_deliveries": 0,
                "review_observations": 0,
                "preparation_observations": 0
            })
            .withColumn(
                "on_time_score",
                (1 - F.col("late_rate")) * 100
            )
            .withColumn(
                "delivery_score",
                F.col("delivery_rate") * 100
            )
            .withColumn(
                "satisfaction_score",
                F.col("avg_review_score") / 5 * 100
            )
            .withColumn(
                "preparation_score",

                F.when(
                    F.col("avg_preparation_days")
                    .isNotNull(),

                    F.greatest(
                        F.lit(0.0),

                        F.least(
                            F.lit(100.0),

                            (
                                maximum
                                - F.col("avg_preparation_days")
                            ) / (maximum - target) * 100
                        )
                    )
                )
            )
            .withColumn(
                "is_eligible",

                (
                    F.col("total_orders")
                    >= config["minimum_orders"]
                )
                & (
                    F.col("evaluable_deliveries")
                    >= config["minimum_evaluable_deliveries"]
                )
                & (
                    F.col("review_observations")
                    >= config["minimum_reviews"]
                )
                & (
                    F.col("preparation_observations")
                    >= config["minimum_preparation_observations"]
                )
            )
            .withColumn(
                "seller_score",

                F.when(
                    F.col("is_eligible"),

                    F.round(
                        F.col("on_time_score")
                        * weights["on_time"]

                        + F.col("delivery_score")
                        * weights["delivery"]

                        + F.col("satisfaction_score")
                        * weights["satisfaction"]

                        + F.col("preparation_score")
                        * weights["preparation"],

                        2
                    )
                )
            )
            .withColumn(
                "seller_category",

                F.when(
                    F.col("seller_score").isNull(),
                    "INSUFFICIENT_DATA"
                )
                .when(
                    F.col("seller_score")
                    >= thresholds["excellent"],
                    "EXCELLENT"
                )
                .when(
                    F.col("seller_score")
                    >= thresholds["good"],
                    "GOOD"
                )
                .when(
                    F.col("seller_score")
                    >= thresholds["average"],
                    "AVERAGE"
                )
                .otherwise("AT_RISK")
            )
            .withColumn(
                "late_rate_pct",
                F.round(F.col("late_rate") * 100, 2)
            )
            .withColumn(
                "delivery_rate_pct",
                F.round(F.col("delivery_rate") * 100, 2)
            )
            .withColumn(
                "_scoring_timestamp",
                F.current_timestamp()
            )
            .persist()
        )

        print("\n===== SELLER SCORING SUMMARY =====")

        print(f"Total sellers: {scores.count()}")

        scores.groupBy(
            "seller_category"
        ).count().show()

        print("\n===== TOP 10 SELLERS =====")

        scores.filter(
            F.col("is_eligible")
        ).select(
            "seller_id",
            "seller_state",
            "total_orders",
            "late_rate_pct",
            "avg_review_score",
            "seller_score",
            "seller_category"
        ).orderBy(
            F.desc("seller_score"),
            F.desc("total_orders")
        ).show(10, truncate=False)

        print("\n===== SELLERS AT RISK =====")

        scores.filter(
            F.col("seller_category") == "AT_RISK"
        ).select(
            "seller_id",
            "total_orders",
            "late_rate_pct",
            "seller_score"
        ).orderBy(
            "seller_score"
        ).show(10, truncate=False)

        scores.write.format("delta").mode(
            "overwrite"
        ).option(
            "overwriteSchema", "true"
        ).save(
            str(GOLD / "analytics/seller_scores")
        )

        scores.unpersist()

        print("\nSELLER SCORING COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
