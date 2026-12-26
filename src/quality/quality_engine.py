
import json
from pathlib import Path

import great_expectations as gx


class QualityEngine:

    def __init__(self, config_path):

        with open(config_path, encoding="utf-8") as file:
            self.config = json.load(file)

        self.context = gx.get_context(mode="ephemeral")

        self.data_source = (
            self.context.data_sources.add_spark(
                name="supply_chain_spark"
            )
        )

    def build_suite(self, table_name):

        rules = self.config[table_name]

        suite = self.context.suites.add(
            gx.ExpectationSuite(
                name=f"{table_name}_quality_suite"
            )
        )

        # Completeness
        for column in rules.get("not_null", []):

            suite.add_expectation(
                gx.expectations.ExpectColumnValuesToNotBeNull(
                    column=column
                )
            )

        # Single-column uniqueness
        for column in rules.get("unique", []):

            suite.add_expectation(
                gx.expectations.ExpectColumnValuesToBeUnique(
                    column=column
                )
            )

        # Composite key uniqueness
        if rules.get("compound_unique"):

            suite.add_expectation(
                gx.expectations.ExpectCompoundColumnsToBeUnique(
                    column_list=rules["compound_unique"]
                )
            )

        # Allowed values
        for column, values in rules.get("in_set", {}).items():

            suite.add_expectation(
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column=column,
                    value_set=values
                )
            )

        # Numeric ranges
        for column, bounds in rules.get("between", {}).items():

            suite.add_expectation(
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column=column,
                    min_value=bounds.get("min"),
                    max_value=bounds.get("max")
                )
            )

        return suite

    def validate(self, df, table_name):

        suite = self.build_suite(table_name)

        asset = self.data_source.add_dataframe_asset(
            name=f"{table_name}_asset"
        )

        batch = asset.add_batch_definition_whole_dataframe(
            name=f"{table_name}_batch"
        )

        validation = self.context.validation_definitions.add(
            gx.ValidationDefinition(
                name=f"{table_name}_validation",
                data=batch,
                suite=suite
            )
        )

        result = validation.run(
            batch_parameters={"dataframe": df}
        )

        return result

    @staticmethod
    def save_report(result, output_path):

        output_path = Path(output_path)

        output_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        with output_path.open("w", encoding="utf-8") as file:

            json.dump(
                result.to_json_dict(),
                file,
                indent=2,
                ensure_ascii=False,
                default=str
            )

    @staticmethod
    def print_report(result, table_name):

        print(f"\n===== QUALITY: {table_name.upper()} =====")

        print(f"Success: {result.success}")

        for rule in result.results:

            print(
                f"Rule: {rule.expectation_config.type}"
            )

            print(
                f"Parameters: {rule.expectation_config.kwargs}"
            )

            print(f"Success: {rule.success}")

            print(
                "Unexpected count:",
                rule.result.get("unexpected_count", "N/A")
            )

            print("----------------------------")

        print(result.statistics)
