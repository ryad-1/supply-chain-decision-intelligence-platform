
from pyspark.sql import functions as F


def duration_days(end_column, start_column):

    return F.round(
        (
            F.col(end_column).cast("long")
            - F.col(start_column).cast("long")
        ) / 86400.0,
        4
    )


def build_fact_orders(
    orders,
    order_items,
    payments,
    reviews
):

    # Aggregate items at order level
    items_agg = (
        order_items.groupBy("order_id")
        .agg(
            F.count("*").alias("item_count"),

            F.countDistinct("seller_id")
            .alias("seller_count"),

            F.sum("price")
            .alias("total_product_value"),

            F.sum("freight_value")
            .alias("total_freight_value")
        )
    )

    # Aggregate payments at order level
    payments_agg = (
        payments.groupBy("order_id")
        .agg(
            F.sum("payment_value")
            .alias("total_payment_value"),

            F.count("*")
            .alias("payment_count")
        )
    )

    # Aggregate reviews at order level
    reviews_agg = (
        reviews.groupBy("order_id")
        .agg(
            F.avg("review_score")
            .alias("average_review_score"),

            F.count("*")
            .alias("review_count")
        )
    )

    fact = (
        orders.select(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        )
        .join(items_agg, "order_id", "left")
        .join(payments_agg, "order_id", "left")
        .join(reviews_agg, "order_id", "left")
        .fillna({
            "item_count": 0,
            "seller_count": 0,
            "payment_count": 0,
            "review_count": 0
        })
    )

    delivered = (
        (F.col("order_status") == "delivered")
        & F.col("order_delivered_customer_date").isNotNull()
    )

    return (
        fact.withColumn(
            "purchase_date_id",
            F.date_format(
                "order_purchase_timestamp",
                "yyyyMMdd"
            ).cast("int")
        )
        .withColumn(
            "delivery_date_id",
            F.date_format(
                "order_delivered_customer_date",
                "yyyyMMdd"
            ).cast("int")
        )
        .withColumn(
            "delivery_days",
            F.when(
                delivered,
                duration_days(
                    "order_delivered_customer_date",
                    "order_purchase_timestamp"
                )
            )
        )
        .withColumn(
            "estimated_delivery_days",
            duration_days(
                "order_estimated_delivery_date",
                "order_purchase_timestamp"
            )
        )
        .withColumn(
            "approval_hours",
            F.round(
                (
                    F.col("order_approved_at").cast("long")
                    - F.col("order_purchase_timestamp")
                    .cast("long")
                ) / 3600.0,
                4
            )
        )
        .withColumn(
            "seller_preparation_days",
            duration_days(
                "order_delivered_carrier_date",
                "order_approved_at"
            )
        )
        .withColumn(
            "transport_days",
            duration_days(
                "order_delivered_customer_date",
                "order_delivered_carrier_date"
            )
        )
        .withColumn(
            "delay_days",
            F.when(
                delivered,
                F.greatest(
                    F.datediff(
                        F.to_date(
                            "order_delivered_customer_date"
                        ),
                        F.to_date(
                            "order_estimated_delivery_date"
                        )
                    ),
                    F.lit(0)
                )
            )
        )
        .withColumn(
            "is_late",
            F.when(
                delivered,
                (
                    F.to_date(
                        "order_delivered_customer_date"
                    )
                    > F.to_date(
                        "order_estimated_delivery_date"
                    )
                ).cast("int")
            )
        )
        .withColumn(
            "is_delivered",
            (F.col("order_status") == "delivered")
            .cast("int")
        )
        .withColumn(
            "is_canceled",
            (F.col("order_status") == "canceled")
            .cast("int")
        )
        .withColumn(
            "order_count",
            F.lit(1)
        )
    )


def build_fact_order_items(order_items, fact_orders):

    return (
        order_items.select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value"
        )
        .join(
            fact_orders.select(
                "order_id",
                "customer_id",
                "purchase_date_id",
                "delivery_date_id",
                "order_status",
                "delivery_days",
                "is_late"
            ),
            "order_id",
            "left"
        )
        .withColumn(
            "total_item_value",
            F.col("price") + F.col("freight_value")
        )
        .withColumn(
            "item_count",
            F.lit(1)
        )
    )
