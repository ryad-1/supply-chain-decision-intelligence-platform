
from pyspark.sql import functions as F


def validate_rows(df, rules):

    conditions = []

    # Required values
    for column in rules.get("not_null", []):

        conditions.append(
            F.when(
                F.col(column).isNull(),
                F.lit(f"NULL_VALUE:{column}")
            )
        )

    # Allowed values
    for column, values in rules.get("in_set", {}).items():

        conditions.append(
            F.when(
                F.col(column).isNotNull()
                & ~F.col(column).isin(values),
                F.lit(f"INVALID_VALUE:{column}")
            )
        )

    # Numeric ranges
    for column, bounds in rules.get("between", {}).items():

        if bounds.get("min") is not None:

            conditions.append(
                F.when(
                    F.col(column) < bounds["min"],
                    F.lit(f"BELOW_MINIMUM:{column}")
                )
            )

        if bounds.get("max") is not None:

            conditions.append(
                F.when(
                    F.col(column) > bounds["max"],
                    F.lit(f"ABOVE_MAXIMUM:{column}")
                )
            )

    # Business key conflicts
    conditions.append(
        F.when(
            F.col("_has_key_conflict"),
            F.lit("DUPLICATE_KEY_CONFLICT")
        )
    )

    errors = F.filter(
        F.array(*conditions),
        lambda error: error.isNotNull()
    )

    return df.withColumn(
        "_quality_errors",
        F.concat(
            F.col("_cast_errors"),
            errors
        )
    )
