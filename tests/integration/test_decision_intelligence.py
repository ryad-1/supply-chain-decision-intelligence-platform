
from pathlib import Path
from datetime import timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]
GOLD = ROOT / "data/gold"


def check_unique(df, keys):

    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"Duplicates {keys}: {duplicates}")

    assert duplicates == 0


def main():

    spark = (
        SparkSession.builder
        .appName("DecisionIntelligenceTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        def read(path):

            return spark.read.format("delta").load(
                str(GOLD / path)
            )

        forecasts = read("predictions/demand_forecasts")
        anomalies = read("intelligence/detected_anomalies")
        metrics = read("intelligence/stream_metrics")
        recommendations = read("intelligence/recommendations")
        sellers = read("analytics/seller_scores")

        print("\n===== FORECAST TESTS =====")

        assert forecasts.count() == 7

        check_unique(forecasts, ["forecast_date"])

        rows = forecasts.orderBy("horizon_day").collect()

        for index, row in enumerate(rows, 1):

            assert row["horizon_day"] == index

            assert row["forecast_date"] == (
                row["forecast_origin"]
                + timedelta(days=index)
            )

            assert row["predicted_orders"] >= 0

        forecasts.orderBy("forecast_date").show()

        print("\n===== ANOMALY TESTS =====")

        assert metrics.count() > 0

        check_unique(metrics, ["window_start"])

        check_unique(anomalies, ["anomaly_id"])

        assert anomalies.filter(
            ~F.col("is_anomaly")
            | F.col("z_score").isNull()
        ).count() == 0

        assert anomalies.count() == metrics.filter(
            "is_anomaly"
        ).count()

        print(f"Windows: {metrics.count()}")
        print(f"Anomalies: {anomalies.count()}")

        print("\n===== RECOMMENDATION TESTS =====")

        check_unique(
            recommendations,
            ["recommendation_id"]
        )

        assert recommendations.filter(
            F.col("recommended_action").isNull()
            | F.col("metric_value").isNull()
            | ~F.col("priority").isin(
                "HIGH", "MEDIUM", "LOW"
            )
        ).count() == 0

        expected = sellers.filter(
            F.col("seller_category") == "AT_RISK"
        ).count()

        actual = recommendations.filter(
            F.col("rule_id") == "SELLER_RISK"
        ).count()

        assert expected == actual

        print(f"Seller risk recommendations: {actual}")

        recommendations.groupBy(
            "rule_id"
        ).count().show()

        print(
            "\nALL DECISION INTELLIGENCE TESTS PASSED"
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
