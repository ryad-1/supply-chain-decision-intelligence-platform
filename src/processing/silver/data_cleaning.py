
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


LOWERCASE_COLUMNS = {
    "customer_city",
    "seller_city",
    "geolocation_city",
    "order_status",
    "payment_type",
    "product_category_name",
    "product_category_name_english"
}

UPPERCASE_COLUMNS = {
    "customer_state",
    "seller_state",
    "geolocation_state"
}


def clean_strings(df):

    for field in df.schema.fields:

        column = field.name

        if column.startswith("_"):
            continue

        if not isinstance(field.dataType, StringType):
            continue

        # Convert empty strings to NULL
        df = df.withColumn(
            column,
            F.when(
                F.trim(F.col(column)) == "",
                F.lit(None).cast("string")
            ).otherwise(F.col(column))
        )

        # Normalize selected columns
        if column in LOWERCASE_COLUMNS:

            df = df.withColumn(
                column,
                F.lower(F.trim(F.col(column)))
            )

        elif column in UPPERCASE_COLUMNS:

            df = df.withColumn(
                column,
                F.upper(F.trim(F.col(column)))
            )

    return df


def handle_missing_values(df, table_name):

    if table_name == "products":

        df = df.fillna({
            "product_category_name": "unknown"
        })

    return df


def clean_data(df, table_name):

    df = clean_strings(df)

    df = handle_missing_values(df, table_name)

    return df
