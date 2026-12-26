
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[3]

GOLD = ROOT / "data/gold"

SILVER = ROOT / "data/silver/batch"


def haversine(lat1, lng1, lat2, lng2):

    latitude1 = F.radians(F.col(lat1))
    latitude2 = F.radians(F.col(lat2))

    delta_lat = latitude2 - latitude1

    delta_lng = (
        F.radians(F.col(lng2))
        - F.radians(F.col(lng1))
    )

    a = (
        F.pow(F.sin(delta_lat / 2), 2)

        + F.cos(latitude1)
        * F.cos(latitude2)
        * F.pow(F.sin(delta_lng / 2), 2)
    )

    safe_a = F.when(
        a.isNotNull(),
        F.least(
            F.lit(1.0),
            F.greatest(F.lit(0.0), a)
        )
    )

    return F.round(
        6371.0088 * 2 * F.asin(F.sqrt(safe_a)),
        2
    )


def save_table(df, category, name):

    df.withColumn(
        "_gold_timestamp",
        F.current_timestamp()
    ).write.format("delta").mode(
        "overwrite"
    ).option(
        "overwriteSchema", "true"
    ).save(str(GOLD / category / name))

    print(f"{name}: {df.count()} rows")


def main():

    spark = (
        SparkSession.builder
        .appName("GeospatialAnalysis")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        geo = spark.read.format("delta").load(
            str(SILVER / "geolocation")
        )

        customers = spark.read.format("delta").load(
            str(GOLD / "dimensions/dim_customer")
        )

        sellers = spark.read.format("delta").load(
            str(GOLD / "dimensions/dim_seller")
        )

        items = spark.read.format("delta").load(
            str(GOLD / "facts/fact_order_items")
        )

        orders = spark.read.format("delta").load(
            str(GOLD / "facts/fact_orders")
        )

        # Approximate bounding box of Brazil.
        valid_geo = geo.filter(
            F.col("geolocation_lat").between(-34, 6)
            & F.col("geolocation_lng").between(-74, -28)
        )

        print("\n===== GEOLOCATION QUALITY =====")

        print(f"Original coordinates: {geo.count()}")

        print(f"Valid coordinates: {valid_geo.count()}")

        dim_geo = valid_geo.groupBy(
            "geolocation_zip_code_prefix",
            "geolocation_state"
        ).agg(
            F.expr(
                "percentile_approx(geolocation_lat, 0.5)"
            ).alias("latitude"),

            F.expr(
                "percentile_approx(geolocation_lng, 0.5)"
            ).alias("longitude"),

            F.count("*").alias("coordinate_observations")
        ).persist()

        save_table(
            dim_geo,
            "dimensions",
            "dim_geolocation"
        )

        customer_geo = (
            customers.alias("c")
            .join(
                dim_geo.alias("g"),

                (
                    F.col("c.customer_zip_code_prefix")
                    == F.col("g.geolocation_zip_code_prefix")
                )
                & (
                    F.col("c.customer_state")
                    == F.col("g.geolocation_state")
                ),

                "left"
            )
            .select(
                "c.customer_id",
                "c.customer_state",
                "c.customer_city",

                F.col("g.latitude")
                .alias("customer_latitude"),

                F.col("g.longitude")
                .alias("customer_longitude")
            )
        )

        seller_geo = (
            sellers.alias("s")
            .join(
                dim_geo.alias("g"),

                (
                    F.col("s.seller_zip_code_prefix")
                    == F.col("g.geolocation_zip_code_prefix")
                )
                & (
                    F.col("s.seller_state")
                    == F.col("g.geolocation_state")
                ),

                "left"
            )
            .select(
                "s.seller_id",
                "s.seller_state",
                "s.seller_city",

                F.col("g.latitude")
                .alias("seller_latitude"),

                F.col("g.longitude")
                .alias("seller_longitude")
            )
        )

        routes = (
            items.select(
                "order_id",
                "seller_id",
                "customer_id"
            ).dropDuplicates(
                ["order_id", "seller_id"]
            )
            .join(
                orders.select(
                    "order_id",
                    "is_late",
                    "delivery_days",
                    "is_delivered"
                ),
                "order_id",
                "inner"
            )
            .join(
                customer_geo,
                "customer_id",
                "left"
            )
            .join(
                seller_geo,
                "seller_id",
                "left"
            )
            .withColumn(
                "distance_km",

                haversine(
                    "seller_latitude",
                    "seller_longitude",
                    "customer_latitude",
                    "customer_longitude"
                )
            )
            .withColumn(
                "distance_category",

                F.when(
                    F.col("distance_km").isNull(),
                    "UNKNOWN"
                )
                .when(
                    F.col("distance_km") < 100,
                    "LOCAL"
                )
                .when(
                    F.col("distance_km") < 500,
                    "REGIONAL"
                )
                .when(
                    F.col("distance_km") < 1500,
                    "LONG_DISTANCE"
                )
                .otherwise("VERY_LONG_DISTANCE")
            )
            .persist()
        )

        print("\n===== DISTANCE COVERAGE =====")

        routes.agg(
            F.count("*").alias("total_routes"),

            F.count("distance_km")
            .alias("known_distances"),

            F.round(
                F.avg("distance_km"),
                2
            ).alias("avg_distance_km"),

            F.max("distance_km")
            .alias("max_distance_km")
        ).show(truncate=False)

        print("\n===== PERFORMANCE BY DISTANCE =====")

        routes.groupBy(
            "distance_category"
        ).agg(
            F.count("*").alias("total_routes"),

            F.count("is_late")
            .alias("evaluable_deliveries"),

            F.round(
                F.avg("delivery_days"),
                2
            ).alias("avg_delivery_days"),

            F.round(
                F.avg("is_late") * 100,
                2
            ).alias("late_rate_pct")
        ).show(truncate=False)

        performance = routes.groupBy(
            "seller_state",
            "customer_state"
        ).agg(
            F.count("*").alias("total_routes"),

            F.countDistinct("order_id")
            .alias("distinct_orders"),

            F.count("distance_km")
            .alias("known_distances"),

            F.count("is_late")
            .alias("evaluable_deliveries"),

            F.sum("is_late")
            .alias("late_routes"),

            F.round(
                F.avg("distance_km"),
                2
            ).alias("avg_distance_km"),

            F.round(
                F.avg("delivery_days"),
                2
            ).alias("avg_delivery_days"),

            F.round(
                F.avg("is_late") * 100,
                2
            ).alias("late_rate_pct")
        )

        save_table(
            routes,
            "analytics",
            "order_routes"
        )

        save_table(
            performance,
            "analytics",
            "route_performance"
        )

        routes.unpersist()
        dim_geo.unpersist()

        print("\nGEOSPATIAL ANALYSIS COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
