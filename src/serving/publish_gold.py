import argparse
import json
import os
import time
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ============================================================
# CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parents[2]
GOLD_PATH = ROOT / "data" / "gold"

POSTGRES_DB = os.environ["POSTGRES_DB"]
POSTGRES_USER = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]

JDBC_URL = f"jdbc:postgresql://postgres:5432/{POSTGRES_DB}"

JDBC_PROPERTIES = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver",
    "batchsize": "1000",
    "numPartitions": "2"
}

with (ROOT / "config/serving/gold_tables.json").open() as file:
    TABLES = [(path, *name.split(".")) for path, name in json.load(file).items()]


def collect_quality(spark):
    reports = ROOT / "data/quality_reports"
    report = max((reports / "batch").glob("*/summary.json"))
    rows = json.loads(report.read_text())
    expected = json.loads((ROOT / "config/spark/silver_schemas.json").read_text())
    if len(rows) != len(expected) or {r["table"] for r in rows} != set(expected):
        raise ValueError("Incomplete batch quality report")
    totals = []
    for layer in ("bronze", "silver", "quarantine"):
        path = ROOT / "data" / layer / "streaming/orders_events"
        totals.append(spark.read.format("delta").load(str(path)).count()
                      if (path / "_delta_log").exists() else 0)
    gx = max((reports / "streaming").glob("batch_*_final.json"),
             key=lambda f: int(f.name.split("_")[1]))
    rows.append(dict(table="orders_events", bronze_rows=totals[0],
                     silver_rows=totals[1], quarantine_rows=totals[2],
                     duplicates_removed=totals[0] - sum(totals[1:]),
                     final_quality_success=json.loads(gx.read_text())["success"]))
    return rows


def publish_quality(connection, rows):
    statement = connection.createStatement()
    statement.execute("""CREATE TABLE IF NOT EXISTS monitoring.quality (
        dataset text PRIMARY KEY, bronze bigint, silver bigint, rejected bigint,
        duplicates bigint, passed boolean, published_at timestamptz)""")
    statement.close()
    insert = connection.prepareStatement("""
        INSERT INTO monitoring.quality VALUES (?, ?, ?, ?, ?, ?, now())
        ON CONFLICT (dataset) DO UPDATE SET
        (bronze,silver,rejected,duplicates,passed,published_at) =
        (excluded.bronze,excluded.silver,excluded.rejected,excluded.duplicates,
         excluded.passed,excluded.published_at)""")
    try:
        for row in rows:
            counts = [row[k] for k in ("bronze_rows", "silver_rows",
                                        "quarantine_rows", "duplicates_removed")]
            if min(counts) < 0 or counts[0] != sum(counts[1:]):
                raise ValueError(f"Invalid balance: {row['table']}")
            insert.setString(1, row["table"])
            for i, n in enumerate(counts, 2):
                insert.setLong(i, n)
            insert.setBoolean(6, row["final_quality_success"])
            insert.executeUpdate()
    finally:
        insert.close()


# ============================================================
# POSTGRESQL CONNECTION
# ============================================================

def get_postgres_connection(spark):

    jvm = spark._jvm

    properties = jvm.java.util.Properties()

    properties.setProperty("user", POSTGRES_USER)
    properties.setProperty("password", POSTGRES_PASSWORD)

    # Use the JDBC driver directly instead of Class.forName
    # to avoid Spark classloader issues.

    driver = jvm.org.postgresql.Driver()

    connection = driver.connect(
        JDBC_URL,
        properties
    )

    if connection is None:
        raise RuntimeError(
            "PostgreSQL JDBC connection failed"
        )

    return connection


# ============================================================
# INITIALIZE DATABASE SCHEMAS
# ============================================================

def initialize_schemas(spark):

    connection = get_postgres_connection(spark)

    try:
        statement = connection.createStatement()

        try:
            for schema in [
                "analytics",
                "predictions",
                "intelligence",
                "monitoring",
                "staging"
            ]:

                statement.execute(
                    f'CREATE SCHEMA IF NOT EXISTS "{schema}"'
                )

        finally:
            statement.close()

    finally:
        connection.close()


# ============================================================
# SQL IDENTIFIER
# ============================================================

def quote_identifier(name):

    return '"' + name.replace('"', '""') + '"'


# ============================================================
# STAGING PUBLICATION
# ============================================================

def stage_table(
    spark,
    source_path,
    target_schema,
    target_table,
    publication_timestamp,
    frame=None
):

    start_time = time.time()

    delta_path = GOLD_PATH / source_path

    staging_table = (
        f"{target_schema}_{target_table}"
    )

    staging_name = f"staging.{staging_table}"

    print(
        f"\nSTAGING: {source_path} -> {staging_name}"
    )

    if frame is None and not delta_path.exists():

        raise FileNotFoundError(
            f"Gold table not found: {delta_path}"
        )

    if frame is None:
        frame = spark.read.format("delta").load(str(delta_path))
    df = frame.withColumn("_published_at", F.lit(publication_timestamp).cast("timestamp"))

    gold_count = df.count()

    # Publish into staging, not into final tables.

    (
        df.coalesce(2)
        .write
        .mode("overwrite")
        .jdbc(
            url=JDBC_URL,
            table=staging_name,
            properties=JDBC_PROPERTIES
        )
    )

    staging_df = spark.read.jdbc(
        url=JDBC_URL,
        table=staging_name,
        properties=JDBC_PROPERTIES
    )

    staging_count = staging_df.count()

    if gold_count != staging_count:

        raise RuntimeError(
            f"Row count mismatch for {staging_name}: "
            f"Gold={gold_count}, "
            f"Staging={staging_count}"
        )

    print(f"Rows validated: {staging_count}")

    print(
        f"Duration: {time.time() - start_time:.2f}s"
    )

    return {
        "source_path": source_path,
        "target_schema": target_schema,
        "target_table": target_table,
        "staging_table": staging_table,
        "row_count": gold_count,
        "columns": df.columns
    }


# ============================================================
# TRANSACTIONAL PUBLICATION
# ============================================================

def publish_transaction(spark, staged_tables):

    quality = collect_quality(spark)
    connection = get_postgres_connection(spark)

    try:

        connection.setAutoCommit(False)

        statement = connection.createStatement()

        try:

            print("\nSTARTING PUBLICATION TRANSACTION")

            # Avoid waiting indefinitely for database locks.

            statement.execute(
                "SET LOCAL lock_timeout = '30s'"
            )

            for table in staged_tables:

                schema = quote_identifier(
                    table["target_schema"]
                )

                table_name = quote_identifier(
                    table["target_table"]
                )

                staging_table = quote_identifier(
                    table["staging_table"]
                )

                target = f"{schema}.{table_name}"

                staging = f'"staging".{staging_table}'

                columns = ", ".join(
                    quote_identifier(column)
                    for column in table["columns"]
                )

                print(f"\nPUBLISHING: {target}")

                # Create the final table if it does not exist.

                statement.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {target}
                    (
                        LIKE {staging} INCLUDING ALL
                    )
                    """
                )

                # Preserve existing tables, permissions
                # and indexes.

                statement.execute(
                    f"TRUNCATE TABLE {target}"
                )

                # Explicit column names avoid relying
                # on physical column order.

                statement.executeUpdate(
                    f"""
                    INSERT INTO {target} ({columns})
                    SELECT {columns}
                    FROM {staging}
                    """
                )

                # Validate the final table before commit.

                result = statement.executeQuery(
                    f"SELECT COUNT(*) FROM {target}"
                )

                try:

                    result.next()

                    final_count = result.getLong(1)

                finally:

                    result.close()

                expected_count = table["row_count"]

                if final_count != expected_count:

                    raise RuntimeError(
                        f"Final validation failed for {target}: "
                        f"Expected={expected_count}, "
                        f"Actual={final_count}"
                    )

                print(f"Gold rows: {expected_count}")
                print(f"PostgreSQL rows: {final_count}")
                print(f"SUCCESS: {target}")

            # Remove staging tables inside the transaction.

            for table in staged_tables:

                staging_table = quote_identifier(
                    table["staging_table"]
                )

                statement.execute(
                    f'DROP TABLE "staging".{staging_table}'
                )

            publish_quality(connection, quality)

            connection.commit()

            print("\nTRANSACTION COMMITTED")

        except Exception:

            connection.rollback()

            print("\nTRANSACTION ROLLED BACK")

            raise

        finally:

            statement.close()

    finally:

        connection.close()


# ============================================================
# MAIN
# ============================================================

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--speed", action="store_true")
    args = parser.parse_args()

    start_time = time.time()

    spark = (
        SparkSession.builder
        .appName("TransactionalGoldPublication")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    publication_timestamp = datetime.now(timezone.utc)

    staged_tables = []

    try:

        initialize_schemas(spark)

        # Phase 1: Stage and validate all Gold tables.

        for source_path, schema, table_name in TABLES:
            if args.speed and not source_path.startswith("intelligence/"):
                continue

            staged_table = stage_table(
                spark=spark,
                source_path=source_path,
                target_schema=schema,
                target_table=table_name,
                publication_timestamp=publication_timestamp
            )

            staged_tables.append(staged_table)

        events = spark.read.format("delta").load(
            str(ROOT / "data/silver/streaming/orders_events"))
        flow = events.groupBy(
            F.date_trunc("minute", "timestamp").alias("received_at"),
            "event_type"
        ).agg(F.count("*").alias("events"),
              F.max("event_time").alias("last_event_time"))
        staged_tables.append(stage_table(
            spark, "silver/streaming/orders_events", "monitoring", "event_flow",
            publication_timestamp, frame=flow))
        print("\nALL STAGING TABLES VALIDATED")

        # Phase 2: Publish all tables atomically.

        publish_transaction(
            spark,
            staged_tables
        )

        total_rows = sum(
            table["row_count"]
            for table in staged_tables
        )

        print("\n" + "=" * 60)

        print("GOLD PUBLICATION COMPLETED")

        print(
            f"Tables published: {len(staged_tables)}"
        )

        print(
            f"Total rows published: {total_rows}"
        )

        print(
            f"Total duration: {time.time() - start_time:.2f}s"
        )

        print("=" * 60)

    except Exception as error:

        print(f"\nPUBLICATION FAILED: {error}")

        raise

    finally:

        spark.stop()


if __name__ == "__main__":

    main()
