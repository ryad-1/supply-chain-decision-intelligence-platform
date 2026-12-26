
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[3]

sys.path.insert(
    0, str(PROJECT_ROOT / "src/quality")
)

from quality_engine import QualityEngine
from row_validation import validate_rows
from type_casting import apply_casts
from data_cleaning import clean_data
from deduplication import deduplicate_data


BRONZE_DIR = PROJECT_ROOT / "data/bronze/batch"
SILVER_DIR = PROJECT_ROOT / "data/silver/batch"
QUARANTINE_DIR = PROJECT_ROOT / "data/quarantine/batch"
REPORT_DIR = PROJECT_ROOT / "data/quality_reports/batch"

SCHEMA_PATH = (
    PROJECT_ROOT / "config/spark/silver_schemas.json"
)

QUALITY_PATH = (
    PROJECT_ROOT / "config/quality/silver_expectations.json"
)


def process_table(spark, table_name, schema, engine, run_id):

    print(f"\n===== PROCESSING {table_name.upper()} =====")

    # 1. Read Bronze
    df = spark.read.format("delta").load(
        str(BRONZE_DIR / table_name)
    )

    bronze_count = df.count()

    # 2. Cast and clean
    typed_df = apply_casts(df, schema["casts"])

    cleaned_df = clean_data(
        typed_df,
        table_name
    )

    # 3. Isolate invalid casts before deduplication
    cast_invalid_df = (
        cleaned_df
        .filter(F.size("_cast_errors") > 0)
        .withColumn(
            "_has_key_conflict",
            F.lit(False)
        )
        .withColumn(
            "_quality_errors",
            F.col("_cast_errors")
        )
    )

    cast_valid_df = cleaned_df.filter(
        F.size("_cast_errors") == 0
    )

    cast_valid_count = cast_valid_df.count()

    # 4. Deduplicate
    prepared_df = deduplicate_data(
        cast_valid_df,
        schema["primary_key"]
    ).persist()

    prepared_count = prepared_df.count()

    duplicates_removed = (
        cast_valid_count - prepared_count
    )

    # 5. Great Expectations validation
    result = engine.validate(
        prepared_df,
        table_name
    )

    engine.print_report(
        result,
        table_name
    )

    engine.save_report(
        result,
        REPORT_DIR / run_id / f"{table_name}.json"
    )

    # 6. Identify invalid rows
    validated_df = validate_rows(
        prepared_df,
        engine.config[table_name]
    ).persist()

    # 7. Separate valid and invalid records
    valid_df = validated_df.filter(
        F.size("_quality_errors") == 0
    )

    invalid_df = validated_df.filter(
        F.size("_quality_errors") > 0
    )

    quarantine_df = (
        invalid_df
        .unionByName(cast_invalid_df)
        .withColumn(
            "_quarantine_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_quality_run_id",
            F.lit(run_id)
        )
    )

    valid_count = valid_df.count()
    quarantine_count = quarantine_df.count()

    # 8. Verify row-level reconciliation
    assert bronze_count == (
        valid_count
        + quarantine_count
        + duplicates_removed
    ), f"Row reconciliation failed: {table_name}"

    # 9. Revalidate Silver candidates with GX
    final_engine = QualityEngine(QUALITY_PATH)

    final_result = final_engine.validate(
        valid_df,
        table_name
    )

    final_engine.save_report(
        final_result,
        REPORT_DIR / run_id / f"{table_name}_final.json"
    )

    if not final_result.success:
        raise RuntimeError(
            f"Final quality validation failed: {table_name}"
        )

    # 10. Prepare Silver metadata
    temporary_columns = [
        column for column in valid_df.columns
        if column.startswith("_raw_")
    ]

    silver_df = (
        valid_df
        .drop(
            *temporary_columns,
            "_cast_errors",
            "_has_key_conflict",
            "_quality_errors"
        )
        .withColumn(
            "_silver_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_quality_run_id",
            F.lit(run_id)
        )
    )

    # 11. Write Quarantine
    quarantine_df.write.format("delta").mode(
        "overwrite"
    ).save(
        str(QUARANTINE_DIR / table_name)
    )

    # 12. Write Silver
    silver_df.write.format("delta").mode(
        "overwrite"
    ).save(
        str(SILVER_DIR / table_name)
    )

    prepared_df.unpersist()
    validated_df.unpersist()

    statistics = {
        "table": table_name,
        "bronze_rows": bronze_count,
        "duplicates_removed": duplicates_removed,
        "silver_rows": valid_count,
        "quarantine_rows": quarantine_count,
        "initial_quality_success": result.success,
        "final_quality_success": final_result.success
    }

    print("\n===== TABLE SUMMARY =====")
    print(json.dumps(statistics, indent=2))

    return statistics


def main():

    spark = (
        SparkSession.builder
        .appName("SilverBatchPipeline")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    try:

        with SCHEMA_PATH.open(encoding="utf-8") as file:
            schemas = json.load(file)

        engine = QualityEngine(QUALITY_PATH)

        results = []

        for table_name, schema in schemas.items():

            statistics = process_table(
                spark,
                table_name,
                schema,
                engine,
                run_id
            )

            results.append(statistics)

        summary_path = (
            REPORT_DIR / run_id / "summary.json"
        )

        summary_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        with summary_path.open(
            "w", encoding="utf-8"
        ) as file:

            json.dump(
                results,
                file,
                indent=2
            )

        print("\n===== SILVER BATCH SUMMARY =====")

        for result in results:
            print(json.dumps(result))

        print("\nSILVER BATCH COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
