
from pathlib import Path
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]

ANALYTICS_PATH = (
    PROJECT_ROOT / "data/gold/analytics"
)


def read_table(spark, name):

    return spark.read.format("delta").load(
        str(ANALYTICS_PATH / name)
    )


def main():

    spark = (
        SparkSession.builder
        .appName("GoldOLAPTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        logistics = read_table(
            spark, "cube_logistics"
        )

        sales = read_table(
            spark, "cube_sales"
        )

        kpis = read_table(
            spark, "logistics_kpis"
        )

        demand = read_table(
            spark, "daily_demand"
        )

        regional = read_table(
            spark, "regional_performance"
        )

        print("\n===== OLAP TABLE COUNTS =====")

        for name, df in [
            ("cube_logistics", logistics),
            ("cube_sales", sales),
            ("logistics_kpis", kpis),
            ("daily_demand", demand),
            ("regional_performance", regional)
        ]:

            count = df.count()

            print(f"{name}: {count}")

            assert count > 0

        assert kpis.count() == 1

        print("\n===== LOGISTICS CUBE GLOBAL TOTAL =====")

        global_logistics = logistics.filter(
            F.col("grouping_level") == 7
        )

        assert global_logistics.count() == 1

        global_logistics.show(truncate=False)

        row = global_logistics.first()

        assert row["total_orders"] == 99441

        assert row["delivered_orders"] == 96478

        assert row["evaluable_deliveries"] == 96470

        assert row["late_orders"] == 6534

        print("\n===== SALES CUBE GLOBAL TOTAL =====")

        global_sales = sales.filter(
            F.col("grouping_level") == 15
        )

        assert global_sales.count() == 1

        global_sales.show(truncate=False)

        row = global_sales.first()

        assert row["total_items"] == 112650

        assert (
            row["total_product_value"]
            == Decimal("13591643.70")
        )

        print("\n===== DAILY DEMAND CONSISTENCY =====")

        demand_summary = demand.agg(
            F.sum("order_count").alias("total_orders"),
            F.sum("item_count").alias("total_items"),
            F.min("date").alias("first_date"),
            F.max("date").alias("last_date"),
            F.count("*").alias("days"),
            F.countDistinct("date").alias("unique_days")
        ).first()

        print(demand_summary.asDict())

        assert demand_summary["total_orders"] == 99441

        assert demand_summary["total_items"] == 112650

        assert (
            demand_summary["days"]
            == demand_summary["unique_days"]
        )

        expected_days = (
            demand_summary["last_date"]
            - demand_summary["first_date"]
        ).days + 1

        assert demand_summary["days"] == expected_days

        print("\n===== REGIONAL CONSISTENCY =====")

        regional_summary = regional.agg(
            F.sum("total_orders").alias("total_orders"),
            F.sum("late_orders").alias("late_orders")
        ).first()

        print(regional_summary.asDict())

        assert regional_summary["total_orders"] == 99441

        assert regional_summary["late_orders"] == 6534

        print("\n===== TOP 10 STATES BY ORDER VOLUME =====")

        regional.groupBy("customer_state").agg(
            F.sum("total_orders").alias("total_orders"),

            F.sum("late_orders").alias("late_orders"),

            F.sum("evaluable_deliveries")
                .alias("evaluable_deliveries")
        ).withColumn(
            "late_rate_pct",
            F.when(
                F.col("evaluable_deliveries") > 0,

                F.round(
                    F.col("late_orders")
                    / F.col("evaluable_deliveries")
                    * 100,
                    2
                )
            )
        ).orderBy(
            F.desc("total_orders")
        ).show(10, truncate=False)

        print("\n===== BUSINESS KPIS =====")

        kpis.show(truncate=False)

        print("\n===== ALL GOLD OLAP TESTS PASSED =====")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
