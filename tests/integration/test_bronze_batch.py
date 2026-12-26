
from pathlib import Path

from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_DIR = PROJECT_ROOT / "data/bronze/batch"
SOURCE_DIR = PROJECT_ROOT / "data/landing/batch"

EXPECTED_COUNTS = {
    "customers": 99441,
    "geolocation": 1000163,
    "orders": 99441,
    "order_items": 112650,
    "order_payments": 103886,
    "order_reviews": 99224,
    "products": 32951,
    "sellers": 3095,
    "product_category_translation": 71,
}

METADATA_COLUMNS = [
    "_source",
    "_source_file",
    "_ingestion_mode",
    "_ingestion_timestamp",
    "_source_file_hash",
]

spark = (
    SparkSession.builder
    .appName("BronzeBatchValidation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:

    total_rows = 0

    for table_name, expected in EXPECTED_COUNTS.items():

        path = BRONZE_DIR / table_name

        df = spark.read.format("delta").load(str(path))

        actual = df.count()

        assert actual == expected, (
            f"{table_name}: expected {expected}, got {actual}"
        )

        assert set(METADATA_COLUMNS).issubset(df.columns)

        total_rows += actual

        print(f"{table_name}: {actual} rows | PASS")

    print(f"\nTotal Bronze rows: {total_rows}")

    orders = (
        spark.read
        .format("delta")
        .load(str(BRONZE_DIR / "orders"))
    )

    print("\n===== ORDERS SCHEMA =====")
    orders.printSchema()

    print("\n===== METADATA SAMPLE =====")

    orders.select(
        "order_id",
        "order_status",
        *METADATA_COLUMNS
    ).show(3, truncate=False)

    print("\n===== ORDERS STATUS DISTRIBUTION =====")

    orders.groupBy("order_status").count().show()

    print("\n===== DELTA HISTORY =====")

    spark.sql(
        f"DESCRIBE HISTORY delta.`{BRONZE_DIR / 'orders'}`"
    ).select(
        "version",
        "timestamp",
        "operation",
        "operationMetrics"
    ).show(truncate=False)

    print("\n===== ALL BRONZE TESTS PASSED =====")

finally:
    spark.stop()
