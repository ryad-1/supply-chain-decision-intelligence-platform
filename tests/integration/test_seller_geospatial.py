
from pathlib import Path
from decimal import Decimal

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
        .appName("SellerGeospatialTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        def read(path):

            return spark.read.format("delta").load(
                str(GOLD / path)
            )

        scores = read("analytics/seller_scores")

        geo = read("dimensions/dim_geolocation")

        routes = read("analytics/order_routes")

        performance = read(
            "analytics/route_performance"
        )

        items = read("facts/fact_order_items")

        print("\n===== SELLER SCORING TESTS =====")

        seller_count = scores.count()

        print(f"Sellers: {seller_count}")

        assert seller_count == 3095

        check_unique(scores, ["seller_id"])

        invalid_scores = scores.filter(
            F.col("seller_score").isNotNull()
            & (
                F.isnan("seller_score")
                | ~F.col("seller_score").between(0, 100)
            )
        ).count()

        assert invalid_scores == 0

        invalid_eligibility = scores.filter(
            F.col("is_eligible")
            != F.col("seller_score").isNotNull()
        ).count()

        assert invalid_eligibility == 0

        total_value = scores.agg(
            F.sum("total_product_value")
            .alias("total")
        ).first()["total"]

        print(f"Total seller product value: {total_value}")

        assert total_value == Decimal("13591643.70")

        scores.groupBy(
            "seller_category"
        ).count().show()

        print("\n===== GEOLOCATION TESTS =====")

        check_unique(
            geo,
            [
                "geolocation_zip_code_prefix",
                "geolocation_state"
            ]
        )

        print(f"Geolocation rows: {geo.count()}")

        assert geo.count() > 0

        check_unique(
            routes,
            ["order_id", "seller_id"]
        )

        expected_routes = items.select(
            "order_id",
            "seller_id"
        ).distinct().count()

        actual_routes = routes.count()

        print(f"Expected routes: {expected_routes}")

        print(f"Actual routes: {actual_routes}")

        assert actual_routes == expected_routes

        invalid_distances = routes.filter(
            F.col("distance_km").isNotNull()
            & (
                F.isnan("distance_km")
                | (F.col("distance_km") < 0)
                | (F.col("distance_km") > 20016)
            )
        ).count()

        assert invalid_distances == 0

        known_distances = routes.filter(
            F.col("distance_km").isNotNull()
        ).count()

        coverage = known_distances / actual_routes * 100

        print(f"Distance coverage: {coverage:.2f}%")

        assert known_distances > 0

        print("\n===== ROUTE PERFORMANCE TESTS =====")

        total_routes = performance.agg(
            F.sum("total_routes").alias("total")
        ).first()["total"]

        assert total_routes == actual_routes

        performance.orderBy(
            F.desc("total_routes")
        ).show(10, truncate=False)

        print(
            "\nALL SELLER AND GEOSPATIAL TESTS PASSED"
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
