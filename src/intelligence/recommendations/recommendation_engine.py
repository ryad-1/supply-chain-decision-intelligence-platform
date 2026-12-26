
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[3]

GOLD = ROOT / "data/gold"

CONFIG = ROOT / "config/business_rules/recommendations.json"


def recommendation(
    df,
    entity_type,
    entity_id,
    rule,
    priority,
    metric_name,
    metric_value,
    action
):

    return df.select(
        F.lit(entity_type).alias("entity_type"),
        entity_id.cast("string").alias("entity_id"),
        F.lit(rule).alias("rule_id"),
        F.lit(priority).alias("priority"),
        F.lit(metric_name).alias("metric_name"),
        metric_value.cast("double").alias("metric_value"),
        F.lit(action).alias("recommended_action")
    )


def main():

    spark = (
        SparkSession.builder
        .appName("RecommendationEngine")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        with open(CONFIG, encoding="utf-8") as file:
            config = json.load(file)

        def read(path):

            return spark.read.format("delta").load(
                str(GOLD / path)
            )

        sellers = read("analytics/seller_scores")
        regions = read("analytics/regional_performance")
        routes = read("analytics/route_performance")
        anomalies = read("intelligence/detected_anomalies")
        forecasts = read("predictions/demand_forecasts")
        demand = read("analytics/daily_demand")

        seller_recommendations = recommendation(
            sellers.filter(
                F.col("seller_category") == "AT_RISK"
            ),
            "SELLER",
            F.col("seller_id"),
            "SELLER_RISK",
            "HIGH",
            "seller_score",
            F.col("seller_score"),
            "Audit seller performance and preparation process."
        )

        regional_metrics = regions.groupBy(
            "customer_state"
        ).agg(
            F.sum("late_orders").alias("late_orders"),
            F.sum("evaluable_deliveries")
            .alias("evaluable_deliveries")
        ).withColumn(
            "late_rate_pct",
            F.when(
                F.col("evaluable_deliveries") > 0,
                F.col("late_orders")
                / F.col("evaluable_deliveries") * 100
            )
        )

        regional_recommendations = recommendation(
            regional_metrics.filter(
                (
                    F.col("late_rate_pct")
                    >= config["regional_late_rate_threshold"]
                )
                & (
                    F.col("evaluable_deliveries")
                    >= config["minimum_regional_deliveries"]
                )
            ),
            "REGION",
            F.col("customer_state"),
            "REGIONAL_DELAY",
            "HIGH",
            "late_rate_pct",
            F.col("late_rate_pct"),
            "Review regional logistics capacity and delivery SLA."
        )

        route_recommendations = recommendation(
            routes.filter(
                (
                    F.col("late_rate_pct")
                    >= config["route_late_rate_threshold"]
                )
                & (
                    F.col("evaluable_deliveries")
                    >= config["minimum_route_deliveries"]
                )
            ),
            "ROUTE",
            F.concat_ws(
                "->",
                "seller_state",
                "customer_state"
            ),
            "ROUTE_DELAY",
            "MEDIUM",
            "late_rate_pct",
            F.col("late_rate_pct"),
            "Review carrier allocation and route delivery estimates."
        )

        anomaly_recommendations = recommendation(
            anomalies,
            "TIME_WINDOW",
            F.col("anomaly_id"),
            "ORDER_SPIKE",
            "HIGH",
            "z_score",
            F.col("z_score"),
            "Investigate order spike and increase processing capacity."
        )

        origin = forecasts.agg(
            F.max("forecast_origin")
        ).first()[0]

        recent = (
            demand.filter(F.col("date") <= F.lit(origin))
            .orderBy(F.desc("date"))
            .limit(7)
            .agg(
                F.sum("order_count").alias("recent_orders")
            )
        )

        future = forecasts.agg(
            F.sum("predicted_orders").alias("forecast_orders")
        )

        growth = recent.crossJoin(future).withColumn(
            "growth_pct",
            F.when(
                F.col("recent_orders") > 0,
                (
                    F.col("forecast_orders")
                    - F.col("recent_orders")
                ) / F.col("recent_orders") * 100
            )
        )

        demand_recommendations = recommendation(
            growth.filter(
                F.col("growth_pct")
                >= config["demand_growth_threshold_pct"]
            ),
            "DEMAND",
            F.lit("GLOBAL"),
            "DEMAND_GROWTH",
            "MEDIUM",
            "growth_pct",
            F.col("growth_pct"),
            "Prepare inventory and logistics resources for forecast demand."
        )

        recommendations = (
            seller_recommendations
            .unionByName(regional_recommendations)
            .unionByName(route_recommendations)
            .unionByName(anomaly_recommendations)
            .unionByName(demand_recommendations)
            .withColumn(
                "recommendation_id",
                F.sha2(
                    F.concat_ws(
                        "|",
                        "rule_id",
                        "entity_type",
                        "entity_id"
                    ),
                    256
                )
            )
            .withColumn(
                "status",
                F.lit("PENDING_REVIEW")
            )
            .withColumn(
                "_generated_at",
                F.current_timestamp()
            )
            .persist()
        )

        recommendations.write.format("delta").mode(
            "overwrite"
        ).option(
            "overwriteSchema", "true"
        ).save(
            str(GOLD / "intelligence/recommendations")
        )

        print("\n===== RECOMMENDATION SUMMARY =====")

        print(
            f"Total recommendations: {recommendations.count()}"
        )

        recommendations.groupBy(
            "rule_id", "priority"
        ).count().show(truncate=False)

        recommendations.select(
            "entity_type",
            "entity_id",
            "priority",
            "metric_name",
            "metric_value",
            "recommended_action"
        ).show(30, truncate=False)

        recommendations.unpersist()

        print("\nRECOMMENDATION ENGINE COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
