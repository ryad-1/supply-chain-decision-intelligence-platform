
from pyspark.sql import functions as F


def apply_casts(df, casts):

    error_conditions = []

    for column, target_type in casts.items():

        raw_column = f"_raw_{column}"

        # Preserve original value
        df = df.withColumn(
            raw_column,
            F.col(column)
        )

        # Convert to target type
        df = df.withColumn(
            column,
            F.expr(
                f"try_cast(`{raw_column}` AS {target_type})"
            )
        )

        # Detect failed conversions
        invalid_cast = (
            F.col(raw_column).isNotNull()
            & (F.trim(F.col(raw_column)) != "")
            & F.col(column).isNull()
        )

        error_conditions.append(
            F.when(
                invalid_cast,
                F.lit(f"INVALID_CAST:{column}")
            )
        )

    if error_conditions:

        df = df.withColumn(
            "_cast_errors",
            F.filter(
                F.array(*error_conditions),
                lambda error: error.isNotNull()
            )
        )

    else:

        df = df.withColumn(
            "_cast_errors",
            F.array().cast("array<string>")
        )

    return df
