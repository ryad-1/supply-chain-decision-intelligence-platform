
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]
BRONZE_DIR = PROJECT_ROOT / "data/bronze/batch"

BUSINESS_KEYS = {
    "customers": ["customer_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "product_category_translation": ["product_category_name"],
    "geolocation": [],
}


def profile_table(spark, table_name, keys):

    df = (
        spark.read
        .format("delta")
        .load(str(BRONZE_DIR / table_name))
    )

    business_columns = [
        c for c in df.columns
        if not c.startswith("_")
    ]

    data = df.select(*business_columns).cache()

    try:

        total = data.count()

        print(f"\n===== {table_name.upper()} =====")
        print(f"Rows: {total}")
        print(f"Business columns: {len(business_columns)}")

        print("\n--- Missing values ---")

        missing = data.agg(*[
            F.count(
                F.when(
                    F.col(c).isNull() |
                    (F.trim(F.col(c)) == ""),
                    1
                )
            ).alias(c)
            for c in business_columns
        ]).first().asDict()

        for column, count in missing.items():

            if count > 0:

                percentage = count / total * 100

                print(
                    f"{column}: "
                    f"{count} ({percentage:.2f}%)"
                )

        if not any(missing.values()):
            print("No missing values")

        print("\n--- Full duplicates ---")

        full_duplicates = total - data.distinct().count()

        print(f"Duplicate rows: {full_duplicates}")

        print("\n--- Business key duplicates ---")

        if keys:

            duplicate_keys = (
                data.groupBy(*keys)
                .count()
                .filter(F.col("count") > 1)
            )

            print(f"Business key: {keys}")
            print(f"Duplicate key groups: {duplicate_keys.count()}")

            duplicate_keys.show(5, truncate=False)

        else:
            print("No business key defined")

    finally:
        data.unpersist()


def main():

    spark = (
        SparkSession.builder
        .appName("BronzeBatchProfiling")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        for table_name, keys in BUSINESS_KEYS.items():

            profile_table(spark, table_name, keys)

        print("\n===== DATA PROFILING COMPLETED =====")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
