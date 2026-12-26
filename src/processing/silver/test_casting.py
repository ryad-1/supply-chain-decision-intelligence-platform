
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from type_casting import apply_casts


PROJECT_ROOT = Path(__file__).resolve().parents[3]

BRONZE_DIR = PROJECT_ROOT / "data/bronze/batch"

CONFIG_PATH = (
    PROJECT_ROOT / "config/spark/silver_schemas.json"
)


def main():

    spark = (
        SparkSession.builder
        .appName("SilverTypeCastingTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        with CONFIG_PATH.open(encoding="utf-8") as file:
            schemas = json.load(file)

        for table_name, config in schemas.items():

            print(f"\n===== {table_name.upper()} =====")

            df = (
                spark.read.format("delta")
                .load(str(BRONZE_DIR / table_name))
            )

            typed_df = apply_casts(
                df,
                config["casts"]
            )

            invalid_df = typed_df.filter(
                F.size("_cast_errors") > 0
            )

            total = typed_df.count()
            invalid_count = invalid_df.count()

            print(f"Total rows: {total}")
            print(f"Valid casts: {total - invalid_count}")
            print(f"Invalid casts: {invalid_count}")

            print("\n--- Target types ---")

            for column in config["casts"]:

                print(
                    f"{column}: "
                    f"{typed_df.schema[column].dataType.simpleString()}"
                )

            if invalid_count > 0:

                print("\n--- Conversion errors ---")

                (
                    invalid_df
                    .groupBy(
                        F.explode("_cast_errors").alias("error")
                    )
                    .count()
                    .show(truncate=False)
                )

        print("\n===== CASTING ANALYSIS COMPLETED =====")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
