
from pyspark.sql import functions as F


def build_dim_date(orders):

    bounds = orders.agg(
        F.min(
            F.to_date("order_purchase_timestamp")
        ).alias("start_date"),

        F.max(
            F.greatest(
                F.to_date("order_purchase_timestamp"),
                F.to_date("order_delivered_customer_date"),
                F.to_date("order_estimated_delivery_date")
            )
        ).alias("end_date")
    )

    return (
        bounds.select(
            F.explode(
                F.sequence(
                    F.col("start_date"),
                    F.col("end_date"),
                    F.expr("INTERVAL 1 DAY")
                )
            ).alias("date")
        )
        .withColumn(
            "date_id",
            F.date_format("date", "yyyyMMdd").cast("int")
        )
        .withColumn("year", F.year("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("month", F.month("date"))
        .withColumn(
            "month_name",
            F.date_format("date", "MMMM")
        )
        .withColumn("week", F.weekofyear("date"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn(
            "day_of_week",
            F.dayofweek("date")
        )
        .withColumn(
            "is_weekend",
            F.col("day_of_week").isin(1, 7)
        )
    )


def build_dim_customer(customers):

    return customers.select(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    )


def build_dim_seller(sellers):

    return sellers.select(
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    )


def build_dim_product(products, translations):

    return (
        products.select(
            "product_id",
            "product_category_name",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
            "product_photos_qty"
        )
        .join(
            translations.select(
                "product_category_name",
                "product_category_name_english"
            ),
            "product_category_name",
            "left"
        )
        .withColumn(
            "product_category_name_english",
            F.coalesce(
                "product_category_name_english",
                "product_category_name"
            )
        )
        .withColumn(
            "product_volume_cm3",
            F.col("product_length_cm")
            * F.col("product_height_cm")
            * F.col("product_width_cm")
        )
    )
