
import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0, str(PROJECT_ROOT / "src/quality")
)

sys.path.insert(
    0, str(PROJECT_ROOT / "src/processing/silver")
)

from quality_engine import QualityEngine
from type_casting import apply_casts
from data_cleaning import clean_data
from deduplication import deduplicate_data


def main():

    spark = (
        SparkSession.builder
        .appName("QualityEngineTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        table_name = "orders"

        schema_path = (
            PROJECT_ROOT
            / "config/spark/silver_schemas.json"
        )

        with schema_path.open(encoding="utf-8") as file:
            schemas = json.load(file)

        config = schemas[table_name]

        # Read Bronze
        df = spark.read.format("delta").load(
            str(
                PROJECT_ROOT
                / "data/bronze/batch"
                / table_name
            )
        )

        # Prepare data
        typed_df = apply_casts(
            df,
            config["casts"]
        )

        invalid_casts = typed_df.filter(
            F.size("_cast_errors") > 0
        ).count()

        assert invalid_casts == 0, (
            f"Invalid casts: {invalid_casts}"
        )

        cleaned_df = clean_data(
            typed_df,
            table_name
        )

        prepared_df = deduplicate_data(
            cleaned_df,
            config["primary_key"]
        ).cache()

        print("Prepared rows:", prepared_df.count())

        # Initialize quality engine
        engine = QualityEngine(
            PROJECT_ROOT
            / "config/quality/silver_expectations.json"
        )

        # Validate data
        result = engine.validate(
            prepared_df,
            table_name
        )

        engine.print_report(
            result,
            table_name
        )

        # Persist quality report
        report_path = (
            PROJECT_ROOT
            / "data/quality_reports/batch/orders.json"
        )

        engine.save_report(
            result,
            report_path
        )

        assert result.statistics[
            "evaluated_expectations"
        ] == 7

        assert report_path.exists()

        prepared_df.unpersist()

        print("\nQUALITY ENGINE TEST SUCCESSFUL")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
