
import great_expectations as gx

from pyspark.sql import SparkSession


def main():

    spark = (
        SparkSession.builder
        .appName("GreatExpectationsTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        # 1. Create test data
        data = [
            ("ORD-001", "delivered", 150.0),
            ("ORD-002", "shipped", 200.0),
            (None, "delivered", 100.0),
            ("ORD-004", "invalid_status", -50.0)
        ]

        df = spark.createDataFrame(
            data,
            ["order_id", "order_status", "price"]
        )

        df.show()

        # 2. Create GX context
        context = gx.get_context(mode="ephemeral")

        # 3. Register Spark data source
        data_source = context.data_sources.add_spark(
            name="spark_source"
        )

        # 4. Create data asset
        data_asset = data_source.add_dataframe_asset(
            name="orders_test"
        )

        # 5. Define batch
        batch_definition = (
            data_asset.add_batch_definition_whole_dataframe(
                name="orders_batch"
            )
        )

        # 6. Create expectation suite
        suite = context.suites.add(
            gx.ExpectationSuite(
                name="orders_quality_suite"
            )
        )

        # 7. Define quality rules
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="order_id"
            )
        )

        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeInSet(
                column="order_status",
                value_set=[
                    "created",
                    "approved",
                    "invoiced",
                    "processing",
                    "shipped",
                    "delivered",
                    "unavailable",
                    "canceled"
                ]
            )
        )

        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="price",
                min_value=0
            )
        )

        # 8. Create validation definition
        validation = context.validation_definitions.add(
            gx.ValidationDefinition(
                name="orders_validation",
                data=batch_definition,
                suite=suite
            )
        )

        # 9. Execute validation
        result = validation.run(
            batch_parameters={"dataframe": df}
        )

        # 10. Display results
        print("\n===== QUALITY RESULTS =====")

        print(f"Overall success: {result.success}")

        for rule in result.results:

            print(
                f"Rule: {rule.expectation_config.type}"
            )

            print(f"Success: {rule.success}")

            print(
                "Unexpected count:",
                rule.result.get("unexpected_count")
            )

            print("----------------------------")

        print("\n===== STATISTICS =====")
        print(result.statistics)

        assert not result.success
        assert result.statistics["evaluated_expectations"] == 3
        assert result.statistics["unsuccessful_expectations"] == 3

        print("\nGX INTEGRATION TEST SUCCESSFUL")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
