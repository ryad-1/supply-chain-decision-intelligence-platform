
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[3]

GOLD_PATH = PROJECT_ROOT / "data/gold"

ANALYTICS_PATH = GOLD_PATH / "analytics"


def register_table(spark, category, name):

    df = spark.read.format("delta").load(
        str(GOLD_PATH / category / name)
    )

    df.createOrReplaceTempView(name)

    return df


def save_table(df, name):

    df.withColumn(
        "_gold_timestamp",
        F.current_timestamp()
    ).write.format("delta").mode(
        "overwrite"
    ).option(
        "overwriteSchema", "true"
    ).save(str(ANALYTICS_PATH / name))

    count = df.count()

    print(f"{name}: {count} rows")


def build_logistics_cube(spark):

    return spark.sql("""
        SELECT
            d.year,
            d.month,
            c.customer_state,

            GROUPING_ID(
                d.year,
                d.month,
                c.customer_state
            ) AS grouping_level,

            COUNT(*) AS total_orders,

            SUM(f.is_delivered)
                AS delivered_orders,

            SUM(f.is_canceled)
                AS canceled_orders,

            COUNT(f.is_late)
                AS evaluable_deliveries,

            SUM(f.is_late)
                AS late_orders,

            ROUND(
                AVG(f.is_late) * 100,
                2
            ) AS late_delivery_rate_pct,

            ROUND(
                AVG(f.delivery_days),
                2
            ) AS avg_delivery_days,

            ROUND(
                AVG(f.transport_days),
                2
            ) AS avg_transport_days,

            ROUND(
                AVG(f.seller_preparation_days),
                2
            ) AS avg_preparation_days,

            ROUND(
                AVG(f.average_review_score),
                2
            ) AS avg_review_score

        FROM fact_orders f

        LEFT JOIN dim_date d
            ON f.purchase_date_id = d.date_id

        LEFT JOIN dim_customer c
            ON f.customer_id = c.customer_id

        GROUP BY CUBE(
            d.year,
            d.month,
            c.customer_state
        )
    """)


def build_sales_cube(spark):

    return spark.sql("""
        SELECT
            d.year,
            d.month,
            c.customer_state,
            p.product_category_name_english,

            GROUPING_ID(
                d.year,
                d.month,
                c.customer_state,
                p.product_category_name_english
            ) AS grouping_level,

            COUNT(*) AS total_items,

            COUNT(DISTINCT f.order_id)
                AS distinct_orders,

            COUNT(DISTINCT f.seller_id)
                AS distinct_sellers,

            SUM(f.price)
                AS total_product_value,

            SUM(f.freight_value)
                AS total_freight_value,

            SUM(f.total_item_value)
                AS total_ordered_value,

            ROUND(
                AVG(f.price),
                2
            ) AS avg_item_price

        FROM fact_order_items f

        LEFT JOIN dim_date d
            ON f.purchase_date_id = d.date_id

        LEFT JOIN dim_customer c
            ON f.customer_id = c.customer_id

        LEFT JOIN dim_product p
            ON f.product_id = p.product_id

        GROUP BY CUBE(
            d.year,
            d.month,
            c.customer_state,
            p.product_category_name_english
        )
    """)


def build_logistics_kpis(spark):

    return spark.sql("""
        SELECT
            COUNT(*) AS total_orders,

            SUM(is_delivered)
                AS delivered_orders,

            SUM(is_canceled)
                AS canceled_orders,

            COUNT(is_late)
                AS evaluable_deliveries,

            SUM(is_late)
                AS late_orders,

            ROUND(
                AVG(is_late) * 100,
                2
            ) AS late_delivery_rate_pct,

            ROUND(
                AVG(is_delivered) * 100,
                2
            ) AS delivery_rate_pct,

            ROUND(
                AVG(is_canceled) * 100,
                2
            ) AS cancellation_rate_pct,

            ROUND(
                AVG(delivery_days),
                2
            ) AS avg_delivery_days,

            ROUND(
                AVG(average_review_score),
                2
            ) AS avg_review_score,

            SUM(total_product_value)
                AS total_product_value,

            SUM(total_freight_value)
                AS total_freight_value,

            SUM(total_payment_value)
                AS total_payment_value

        FROM fact_orders
    """)


def build_daily_demand(spark):

    return spark.sql("""
        WITH daily_orders AS (

            SELECT
                purchase_date_id,

                COUNT(*) AS order_count,

                SUM(item_count) AS item_count,

                SUM(total_product_value)
                    AS total_product_value,

                SUM(is_canceled)
                    AS canceled_orders

            FROM fact_orders

            GROUP BY purchase_date_id
        ),

        purchase_bounds AS (

            SELECT
                MIN(purchase_date_id) AS min_date,
                MAX(purchase_date_id) AS max_date

            FROM fact_orders
        )

        SELECT
            d.date,
            d.date_id,
            d.year,
            d.month,
            d.day_of_week,
            d.is_weekend,

            COALESCE(o.order_count, 0)
                AS order_count,

            COALESCE(o.item_count, 0)
                AS item_count,

            COALESCE(o.total_product_value, 0)
                AS total_product_value,

            COALESCE(o.canceled_orders, 0)
                AS canceled_orders

        FROM dim_date d

        CROSS JOIN purchase_bounds b

        LEFT JOIN daily_orders o
            ON d.date_id = o.purchase_date_id

        WHERE d.date_id BETWEEN
            b.min_date AND b.max_date

        ORDER BY d.date
    """)


def build_regional_performance(spark):

    return spark.sql("""
        SELECT
            c.customer_state,
            c.customer_city,

            COUNT(*) AS total_orders,

            SUM(f.is_delivered)
                AS delivered_orders,

            COUNT(f.is_late)
                AS evaluable_deliveries,

            SUM(f.is_late)
                AS late_orders,

            ROUND(
                AVG(f.is_late) * 100,
                2
            ) AS late_delivery_rate_pct,

            ROUND(
                AVG(f.delivery_days),
                2
            ) AS avg_delivery_days,

            SUM(f.total_product_value)
                AS total_product_value

        FROM fact_orders f

        LEFT JOIN dim_customer c
            ON f.customer_id = c.customer_id

        GROUP BY
            c.customer_state,
            c.customer_city
    """)


def main():

    spark = (
        SparkSession.builder
        .appName("GoldOLAPPipeline")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        for name in [
            "dim_date",
            "dim_customer",
            "dim_seller",
            "dim_product"
        ]:

            register_table(
                spark, "dimensions", name
            )

        for name in [
            "fact_orders",
            "fact_order_items"
        ]:

            register_table(
                spark, "facts", name
            )

        print("\n===== BUILDING OLAP CUBES =====")

        save_table(
            build_logistics_cube(spark),
            "cube_logistics"
        )

        save_table(
            build_sales_cube(spark),
            "cube_sales"
        )

        print("\n===== BUILDING BUSINESS KPIS =====")

        save_table(
            build_logistics_kpis(spark),
            "logistics_kpis"
        )

        save_table(
            build_daily_demand(spark),
            "daily_demand"
        )

        save_table(
            build_regional_performance(spark),
            "regional_performance"
        )

        print("\nGOLD OLAP COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
