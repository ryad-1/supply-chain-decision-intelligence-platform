
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dimensions import (
    build_dim_date,
    build_dim_customer,
    build_dim_seller,
    build_dim_product
)

from facts import (
    build_fact_orders,
    build_fact_order_items
)


PROJECT_ROOT = Path(__file__).resolve().parents[3]

SILVER_PATH = PROJECT_ROOT / "data/silver/batch"

GOLD_PATH = PROJECT_ROOT / "data/gold"


def read_silver(spark, table_name):

    return (
        spark.read.format("delta")
        .load(str(SILVER_PATH / table_name))
    )


def write_gold(df, category, table_name):

    path = GOLD_PATH / category / table_name

    output = df.withColumn(
        "_gold_timestamp",
        F.current_timestamp()
    )

    output.write.format("delta").mode(
        "overwrite"
    ).option(
        "overwriteSchema", "true"
    ).save(str(path))

    count = df.count()

    print(f"{table_name}: {count} rows")

    return count


def main():

    spark = (
        SparkSession.builder
        .appName("GoldBatchPipeline")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("\n===== READING SILVER TABLES =====")

        orders = read_silver(spark, "orders")
        customers = read_silver(spark, "customers")
        sellers = read_silver(spark, "sellers")
        products = read_silver(spark, "products")
        items = read_silver(spark, "order_items")
        payments = read_silver(spark, "order_payments")
        reviews = read_silver(spark, "order_reviews")

        translations = read_silver(
            spark,
            "product_category_translation"
        )

        print("\n===== BUILDING DIMENSIONS =====")

        dimensions = {
            "dim_date": build_dim_date(orders),

            "dim_customer":
                build_dim_customer(customers),

            "dim_seller":
                build_dim_seller(sellers),

            "dim_product":
                build_dim_product(
                    products,
                    translations
                )
        }

        summary = {}

        for name, df in dimensions.items():

            summary[name] = write_gold(
                df, "dimensions", name
            )

        print("\n===== BUILDING FACT TABLES =====")

        fact_orders = build_fact_orders(
            orders,
            items,
            payments,
            reviews
        ).persist()

        try:

            summary["fact_orders"] = write_gold(
                fact_orders,
                "facts",
                "fact_orders"
            )

            fact_items = build_fact_order_items(
                items,
                fact_orders
            )

            summary["fact_order_items"] = write_gold(
                fact_items,
                "facts",
                "fact_order_items"
            )

        finally:

            fact_orders.unpersist()

        print("\n===== GOLD BATCH SUMMARY =====")

        for name, count in summary.items():

            print(f"{name}: {count}")

        print("\nGOLD BATCH COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
