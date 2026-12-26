
import hashlib
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[3]

SOURCE_DIR = PROJECT_ROOT / "data/landing/batch"
BRONZE_DIR = PROJECT_ROOT / "data/bronze/batch"


DATASETS = {
    "olist_customers_dataset.csv": "customers",
    "olist_geolocation_dataset.csv": "geolocation",
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "product_category_name_translation.csv":
        "product_category_translation",
}


def calculate_file_hash(file_path):

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:

        for block in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(block)

    return sha256.hexdigest()


def ingest_dataset(spark, filename, table_name):

    source_path = SOURCE_DIR / filename
    target_path = BRONZE_DIR / table_name

    if not source_path.is_file():
        raise FileNotFoundError(source_path)

    file_hash = calculate_file_hash(source_path)

    print(f"\n===== INGESTION: {table_name} =====")

    if (target_path / "_delta_log").exists():

        existing = (
            spark.read
            .format("delta")
            .load(str(target_path))
        )

        already_ingested = (
            existing
            .filter(F.col("_source_file_hash") == file_hash)
            .limit(1)
            .count() > 0
        )

        if already_ingested:
            print("SKIPPED: File already ingested")
            return

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(str(source_path))
    )

    bronze_df = (
        df
        .withColumn("_source", F.lit("olist"))
        .withColumn("_source_file", F.lit(filename))
        .withColumn("_ingestion_mode", F.lit("batch"))
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_source_file_hash", F.lit(file_hash))
    )

    row_count = bronze_df.count()

    (
        bronze_df.write
        .format("delta")
        .mode("append")
        .save(str(target_path))
    )

    print(f"Rows ingested: {row_count}")
    print(f"Target: {target_path}")
    print("STATUS: SUCCESS")


def main():

    spark = (
        SparkSession.builder
        .appName("SupplyChainBronzeBatch")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        for filename, table_name in DATASETS.items():
            ingest_dataset(spark, filename, table_name)

        print("\n===== BRONZE BATCH COMPLETED =====")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
