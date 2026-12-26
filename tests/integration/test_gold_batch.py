
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]

GOLD_PATH = PROJECT_ROOT / "data/gold"

SILVER_PATH = PROJECT_ROOT / "data/silver/batch"


def read_delta(spark, path):

    return spark.read.format("delta").load(str(path))


def check_unique(df, keys, name):

    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"{name} duplicates: {duplicates}")

    assert duplicates == 0, name


def check_reference(
    fact,
    dimension,
    fact_key,
    dimension_key,
    name
):

    missing = (
        fact.filter(F.col(fact_key).isNotNull())
        .join(
            dimension.select(
                F.col(dimension_key).alias(fact_key)
            ),
            fact_key,
            "left_anti"
        )
        .count()
    )

    print(f"{name} missing references: {missing}")

    assert missing == 0, name


def main():

    spark = (
        SparkSession.builder
        .appName("GoldBatchTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        date = read_delta(
            spark, GOLD_PATH / "dimensions/dim_date"
        )

        customers = read_delta(
            spark, GOLD_PATH / "dimensions/dim_customer"
        )

        sellers = read_delta(
            spark, GOLD_PATH / "dimensions/dim_seller"
        )

        products = read_delta(
            spark, GOLD_PATH / "dimensions/dim_product"
        )

        orders = read_delta(
            spark, GOLD_PATH / "facts/fact_orders"
        )

        items = read_delta(
            spark, GOLD_PATH / "facts/fact_order_items"
        )

        silver_items = read_delta(
            spark, SILVER_PATH / "order_items"
        )

        print("\n===== ROW COUNTS =====")

        tables = [
            ("dim_date", date, None),
            ("dim_customer", customers, 99441),
            ("dim_seller", sellers, 3095),
            ("dim_product", products, 32951),
            ("fact_orders", orders, 99441),
            ("fact_order_items", items, 112650)
        ]

        for name, df, expected in tables:

            count = df.count()

            print(f"{name}: {count}")

            if expected is not None:

                assert count == expected, name

            else:

                assert count > 0, name

        print("\n===== PRIMARY KEY CHECKS =====")

        check_unique(date, ["date_id"], "dim_date")

        check_unique(
            customers,
            ["customer_id"],
            "dim_customer"
        )

        check_unique(
            sellers,
            ["seller_id"],
            "dim_seller"
        )

        check_unique(
            products,
            ["product_id"],
            "dim_product"
        )

        check_unique(
            orders,
            ["order_id"],
            "fact_orders"
        )

        check_unique(
            items,
            ["order_id", "order_item_id"],
            "fact_order_items"
        )

        print("\n===== REFERENTIAL INTEGRITY =====")

        check_reference(
            orders, customers,
            "customer_id", "customer_id",
            "Orders -> Customers"
        )

        check_reference(
            items, orders,
            "order_id", "order_id",
            "Items -> Orders"
        )

        check_reference(
            items, sellers,
            "seller_id", "seller_id",
            "Items -> Sellers"
        )

        check_reference(
            items, products,
            "product_id", "product_id",
            "Items -> Products"
        )

        check_reference(
            orders, date,
            "purchase_date_id", "date_id",
            "Orders -> Purchase Date"
        )

        check_reference(
            orders, date,
            "delivery_date_id", "date_id",
            "Orders -> Delivery Date"
        )

        print("\n===== FINANCIAL CONSISTENCY =====")

        silver_total = silver_items.agg(
            F.sum("price").alias("total")
        ).first()["total"]

        gold_items_total = items.agg(
            F.sum("price").alias("total")
        ).first()["total"]

        gold_orders_total = orders.agg(
            F.sum("total_product_value").alias("total")
        ).first()["total"]

        print(f"Silver items total: {silver_total}")
        print(f"Gold items total: {gold_items_total}")
        print(f"Gold orders total: {gold_orders_total}")

        assert silver_total == gold_items_total
        assert silver_total == gold_orders_total

        print("\n===== LOGISTICS KPIS =====")

        orders.agg(
            F.count("*").alias("total_orders"),

            F.sum("is_delivered")
            .alias("delivered_orders"),

            F.sum("is_canceled")
            .alias("canceled_orders"),

            F.count("is_late")
            .alias("evaluable_deliveries"),

            F.sum("is_late")
            .alias("late_orders"),

            F.round(
                F.avg("is_late") * 100,
                2
            ).alias("late_delivery_rate_pct"),

            F.round(
                F.avg("delivery_days"),
                2
            ).alias("avg_delivery_days"),

            F.round(
                F.avg("average_review_score"),
                2
            ).alias("avg_review_score")
        ).show(truncate=False)

        print("\n===== ALL GOLD BATCH TESTS PASSED =====")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
