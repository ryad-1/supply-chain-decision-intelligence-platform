
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def deduplicate_data(df, primary_key):

    business_columns = [
        column for column in df.columns
        if not column.startswith("_")
    ]

    # Remove identical business records
    df = df.dropDuplicates(business_columns)

    # Detect conflicting business keys
    if primary_key:

        key_window = Window.partitionBy(*primary_key)

        df = df.withColumn(
            "_duplicate_key_count",
            F.count("*").over(key_window)
        )

        df = df.withColumn(
            "_has_key_conflict",
            F.col("_duplicate_key_count") > 1
        )

        df = df.drop("_duplicate_key_count")

    else:

        df = df.withColumn(
            "_has_key_conflict",
            F.lit(False)
        )

    return df
