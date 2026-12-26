# Catalogue physique

Les types Delta proviennent du dernier enregistrement metaData disponible dans les journaux JSON. La section SQL reflète le schéma de publication actif.

## bronze/batch/customers

Champ | Type Spark
---|---
`customer_id` | string
`customer_unique_id` | string
`customer_zip_code_prefix` | string
`customer_city` | string
`customer_state` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string

## bronze/batch/geolocation

Champ | Type Spark
---|---
`geolocation_zip_code_prefix` | string
`geolocation_lat` | string
`geolocation_lng` | string
`geolocation_city` | string
`geolocation_state` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string

## bronze/batch/order_items

Champ | Type Spark
---|---
`order_id` | string
`order_item_id` | string
`product_id` | string
`seller_id` | string
`shipping_limit_date` | string
`price` | string
`freight_value` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string

## bronze/batch/order_payments

Champ | Type Spark
---|---
`order_id` | string
`payment_sequential` | string
`payment_type` | string
`payment_installments` | string
`payment_value` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string

## bronze/batch/order_reviews

Champ | Type Spark
---|---
`review_id` | string
`order_id` | string
`review_score` | string
`review_comment_title` | string
`review_comment_message` | string
`review_creation_date` | string
`review_answer_timestamp` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string

## bronze/batch/orders

Champ | Type Spark
---|---
`order_id` | string
`customer_id` | string
`order_status` | string
`order_purchase_timestamp` | string
`order_approved_at` | string
`order_delivered_carrier_date` | string
`order_delivered_customer_date` | string
`order_estimated_delivery_date` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string

## bronze/batch/product_category_translation

Champ | Type Spark
---|---
`product_category_name` | string
`product_category_name_english` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string

## bronze/batch/products

Champ | Type Spark
---|---
`product_id` | string
`product_category_name` | string
`product_name_lenght` | string
`product_description_lenght` | string
`product_photos_qty` | string
`product_weight_g` | string
`product_length_cm` | string
`product_height_cm` | string
`product_width_cm` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string

## bronze/batch/sellers

Champ | Type Spark
---|---
`seller_id` | string
`seller_zip_code_prefix` | string
`seller_city` | string
`seller_state` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string

## bronze/streaming/orders_events

Champ | Type Spark
---|---
`key` | binary
`value` | binary
`topic` | string
`partition` | integer
`offset` | long
`timestamp` | timestamp
`timestampType` | integer
`headers` | array
`_kafka_key` | string
`_raw_payload` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_nifi_ingestion_timestamp` | string
`_ingestion_timestamp` | timestamp

## gold/analytics/cube_logistics

Publication vers `analytics.cube_logistics`.

Champ | Type Spark
---|---
`year` | integer
`month` | integer
`customer_state` | string
`grouping_level` | long
`total_orders` | long
`delivered_orders` | long
`canceled_orders` | long
`evaluable_deliveries` | long
`late_orders` | long
`late_delivery_rate_pct` | double
`avg_delivery_days` | double
`avg_transport_days` | double
`avg_preparation_days` | double
`avg_review_score` | double
`_gold_timestamp` | timestamp

## gold/analytics/cube_sales

Publication vers `analytics.cube_sales`.

Champ | Type Spark
---|---
`year` | integer
`month` | integer
`customer_state` | string
`product_category_name_english` | string
`grouping_level` | long
`total_items` | long
`distinct_orders` | long
`distinct_sellers` | long
`total_product_value` | decimal(22,2)
`total_freight_value` | decimal(22,2)
`total_ordered_value` | decimal(23,2)
`avg_item_price` | decimal(13,2)
`_gold_timestamp` | timestamp

## gold/analytics/daily_demand

Publication vers `analytics.daily_demand`.

Champ | Type Spark
---|---
`date` | date
`date_id` | integer
`year` | integer
`month` | integer
`day_of_week` | integer
`is_weekend` | boolean
`order_count` | long
`item_count` | long
`total_product_value` | decimal(32,2)
`canceled_orders` | long
`_gold_timestamp` | timestamp

## gold/analytics/logistics_kpis

Publication vers `analytics.logistics_kpis`.

Champ | Type Spark
---|---
`total_orders` | long
`delivered_orders` | long
`canceled_orders` | long
`evaluable_deliveries` | long
`late_orders` | long
`late_delivery_rate_pct` | double
`delivery_rate_pct` | double
`cancellation_rate_pct` | double
`avg_delivery_days` | double
`avg_review_score` | double
`total_product_value` | decimal(32,2)
`total_freight_value` | decimal(32,2)
`total_payment_value` | decimal(32,2)
`_gold_timestamp` | timestamp

## gold/analytics/order_routes

Champ | Type Spark
---|---
`seller_id` | string
`customer_id` | string
`order_id` | string
`is_late` | integer
`delivery_days` | double
`is_delivered` | integer
`customer_state` | string
`customer_city` | string
`customer_latitude` | double
`customer_longitude` | double
`seller_state` | string
`seller_city` | string
`seller_latitude` | double
`seller_longitude` | double
`distance_km` | double
`distance_category` | string
`_gold_timestamp` | timestamp

## gold/analytics/regional_performance

Publication vers `analytics.regional_performance`.

Champ | Type Spark
---|---
`customer_state` | string
`customer_city` | string
`total_orders` | long
`delivered_orders` | long
`evaluable_deliveries` | long
`late_orders` | long
`late_delivery_rate_pct` | double
`avg_delivery_days` | double
`total_product_value` | decimal(32,2)
`_gold_timestamp` | timestamp

## gold/analytics/route_performance

Publication vers `analytics.route_performance`.

Champ | Type Spark
---|---
`seller_state` | string
`customer_state` | string
`total_routes` | long
`distinct_orders` | long
`known_distances` | long
`evaluable_deliveries` | long
`late_routes` | long
`avg_distance_km` | double
`avg_delivery_days` | double
`late_rate_pct` | double
`_gold_timestamp` | timestamp

## gold/analytics/seller_scores

Publication vers `analytics.seller_scores`.

Champ | Type Spark
---|---
`seller_id` | string
`seller_zip_code_prefix` | string
`seller_city` | string
`seller_state` | string
`_gold_timestamp` | timestamp
`total_orders` | long
`total_items` | long
`total_product_value` | decimal(32,2)
`total_freight_value` | decimal(32,2)
`delivered_orders` | long
`canceled_orders` | long
`evaluable_deliveries` | long
`late_orders` | long
`late_rate` | double
`delivery_rate` | double
`avg_delivery_days` | double
`avg_review_score` | double
`review_observations` | long
`avg_preparation_days` | double
`preparation_observations` | long
`multi_seller_orders` | long
`on_time_score` | double
`delivery_score` | double
`satisfaction_score` | double
`preparation_score` | double
`is_eligible` | boolean
`seller_score` | double
`seller_category` | string
`late_rate_pct` | double
`delivery_rate_pct` | double
`_scoring_timestamp` | timestamp

## gold/dimensions/dim_customer

Champ | Type Spark
---|---
`customer_id` | string
`customer_unique_id` | string
`customer_zip_code_prefix` | string
`customer_city` | string
`customer_state` | string
`_gold_timestamp` | timestamp

## gold/dimensions/dim_date

Champ | Type Spark
---|---
`date` | date
`date_id` | integer
`year` | integer
`quarter` | integer
`month` | integer
`month_name` | string
`week` | integer
`day` | integer
`day_of_week` | integer
`is_weekend` | boolean
`_gold_timestamp` | timestamp

## gold/dimensions/dim_geolocation

Champ | Type Spark
---|---
`geolocation_zip_code_prefix` | string
`geolocation_state` | string
`latitude` | double
`longitude` | double
`coordinate_observations` | long
`_gold_timestamp` | timestamp

## gold/dimensions/dim_product

Champ | Type Spark
---|---
`product_category_name` | string
`product_id` | string
`product_weight_g` | double
`product_length_cm` | double
`product_height_cm` | double
`product_width_cm` | double
`product_photos_qty` | integer
`product_category_name_english` | string
`product_volume_cm3` | double
`_gold_timestamp` | timestamp

## gold/dimensions/dim_seller

Champ | Type Spark
---|---
`seller_id` | string
`seller_zip_code_prefix` | string
`seller_city` | string
`seller_state` | string
`_gold_timestamp` | timestamp

## gold/facts/fact_order_items

Champ | Type Spark
---|---
`order_id` | string
`order_item_id` | integer
`product_id` | string
`seller_id` | string
`shipping_limit_date` | timestamp
`price` | decimal(12,2)
`freight_value` | decimal(12,2)
`customer_id` | string
`purchase_date_id` | integer
`delivery_date_id` | integer
`order_status` | string
`delivery_days` | double
`is_late` | integer
`total_item_value` | decimal(13,2)
`item_count` | integer
`_gold_timestamp` | timestamp

## gold/facts/fact_orders

Champ | Type Spark
---|---
`order_id` | string
`customer_id` | string
`order_status` | string
`order_purchase_timestamp` | timestamp
`order_approved_at` | timestamp
`order_delivered_carrier_date` | timestamp
`order_delivered_customer_date` | timestamp
`order_estimated_delivery_date` | timestamp
`item_count` | long
`seller_count` | long
`total_product_value` | decimal(22,2)
`total_freight_value` | decimal(22,2)
`total_payment_value` | decimal(22,2)
`payment_count` | long
`average_review_score` | double
`review_count` | long
`purchase_date_id` | integer
`delivery_date_id` | integer
`delivery_days` | double
`estimated_delivery_days` | double
`approval_hours` | double
`seller_preparation_days` | double
`transport_days` | double
`delay_days` | integer
`is_late` | integer
`is_delivered` | integer
`is_canceled` | integer
`order_count` | integer
`_gold_timestamp` | timestamp

## gold/features/delivery_features

Champ | Type Spark
---|---
`order_id` | string
`order_purchase_timestamp` | timestamp
`order_delivered_customer_date` | timestamp
`customer_state` | string
`item_count` | long
`seller_count` | long
`total_product_value` | double
`total_freight_value` | double
`estimated_delivery_days` | double
`purchase_month` | integer
`purchase_day_of_week` | integer
`purchase_hour` | integer
`is_weekend` | integer
`is_late` | double
`delivery_days` | double
`_feature_timestamp` | timestamp

## gold/intelligence/detected_anomalies

Publication vers `intelligence.detected_anomalies`.

Champ | Type Spark
---|---
`window_start` | timestamp
`window_end` | timestamp
`event_count` | long
`baseline_count` | long
`baseline_mean` | double
`baseline_stddev` | double
`z_score` | double
`is_anomaly` | boolean
`anomaly_type` | string
`anomaly_id` | string
`_detected_at` | timestamp
`_batch_id` | integer

## gold/intelligence/recommendations

Publication vers `intelligence.recommendations`.

Champ | Type Spark
---|---
`entity_type` | string
`entity_id` | string
`rule_id` | string
`priority` | string
`metric_name` | string
`metric_value` | double
`recommended_action` | string
`recommendation_id` | string
`status` | string
`_generated_at` | timestamp

## gold/intelligence/stream_metrics

Publication vers `monitoring.stream_metrics`.

Champ | Type Spark
---|---
`window_start` | timestamp
`window_end` | timestamp
`event_count` | long
`baseline_count` | long
`baseline_mean` | double
`baseline_stddev` | double
`z_score` | double
`is_anomaly` | boolean
`anomaly_type` | string
`anomaly_id` | string
`_detected_at` | timestamp
`_batch_id` | integer

## gold/predictions/delay_predictions

Publication vers `predictions.delay_predictions`.

Champ | Type Spark
---|---
`order_id` | string
`order_purchase_timestamp` | timestamp
`customer_state` | string
`actual_is_late` | integer
`predicted_is_late` | integer
`late_probability` | double
`model_run_id` | string
`decision_threshold` | double
`_prediction_timestamp` | timestamp

## gold/predictions/delivery_predictions

Publication vers `predictions.delivery_predictions`.

Champ | Type Spark
---|---
`order_id` | string
`order_purchase_timestamp` | timestamp
`customer_state` | string
`estimated_delivery_days` | double
`actual_delivery_days` | double
`predicted_delivery_days` | double
`absolute_error_days` | double
`model_run_id` | string
`_prediction_timestamp` | timestamp

## gold/predictions/demand_forecasts

Publication vers `predictions.demand_forecasts`.

Champ | Type Spark
---|---
`forecast_date` | date
`horizon_day` | long
`predicted_orders` | long
`forecast_origin` | date
`forecast_method` | string
`model_run_id` | string
`_forecast_timestamp` | timestamp

## gold/reconciliation/orders_events_unified

Champ | Type Spark
---|---
`event_id` | string
`order_id` | string
`event_type` | string
`event_time` | timestamp
`order_status` | string
`customer_id` | string
`estimated_delivery_date` | timestamp
`event_hash` | string
`seen_in_batch` | boolean
`seen_in_stream` | boolean
`_reconciled_at` | timestamp

## quarantine/batch/customers

Champ | Type Spark
---|---
`customer_id` | string
`customer_unique_id` | string
`customer_zip_code_prefix` | string
`customer_city` | string
`customer_state` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_cast_errors` | array
`_has_key_conflict` | boolean
`_quality_errors` | array
`_quarantine_timestamp` | timestamp
`_quality_run_id` | string

## quarantine/batch/geolocation

Champ | Type Spark
---|---
`geolocation_zip_code_prefix` | string
`geolocation_lat` | double
`geolocation_lng` | double
`geolocation_city` | string
`geolocation_state` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_raw_geolocation_lat` | string
`_raw_geolocation_lng` | string
`_cast_errors` | array
`_has_key_conflict` | boolean
`_quality_errors` | array
`_quarantine_timestamp` | timestamp
`_quality_run_id` | string

## quarantine/batch/order_items

Champ | Type Spark
---|---
`order_id` | string
`order_item_id` | integer
`product_id` | string
`seller_id` | string
`shipping_limit_date` | timestamp
`price` | decimal(12,2)
`freight_value` | decimal(12,2)
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_raw_order_item_id` | string
`_raw_shipping_limit_date` | string
`_raw_price` | string
`_raw_freight_value` | string
`_cast_errors` | array
`_has_key_conflict` | boolean
`_quality_errors` | array
`_quarantine_timestamp` | timestamp
`_quality_run_id` | string

## quarantine/batch/order_payments

Champ | Type Spark
---|---
`order_id` | string
`payment_sequential` | integer
`payment_type` | string
`payment_installments` | integer
`payment_value` | decimal(12,2)
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_raw_payment_sequential` | string
`_raw_payment_installments` | string
`_raw_payment_value` | string
`_cast_errors` | array
`_has_key_conflict` | boolean
`_quality_errors` | array
`_quarantine_timestamp` | timestamp
`_quality_run_id` | string

## quarantine/batch/order_reviews

Champ | Type Spark
---|---
`review_id` | string
`order_id` | string
`review_score` | integer
`review_comment_title` | string
`review_comment_message` | string
`review_creation_date` | timestamp
`review_answer_timestamp` | timestamp
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_raw_review_score` | string
`_raw_review_creation_date` | string
`_raw_review_answer_timestamp` | string
`_cast_errors` | array
`_has_key_conflict` | boolean
`_quality_errors` | array
`_quarantine_timestamp` | timestamp
`_quality_run_id` | string

## quarantine/batch/orders

Champ | Type Spark
---|---
`order_id` | string
`customer_id` | string
`order_status` | string
`order_purchase_timestamp` | timestamp
`order_approved_at` | timestamp
`order_delivered_carrier_date` | timestamp
`order_delivered_customer_date` | timestamp
`order_estimated_delivery_date` | timestamp
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_raw_order_purchase_timestamp` | string
`_raw_order_approved_at` | string
`_raw_order_delivered_carrier_date` | string
`_raw_order_delivered_customer_date` | string
`_raw_order_estimated_delivery_date` | string
`_cast_errors` | array
`_has_key_conflict` | boolean
`_quality_errors` | array
`_quarantine_timestamp` | timestamp
`_quality_run_id` | string

## quarantine/batch/product_category_translation

Champ | Type Spark
---|---
`product_category_name` | string
`product_category_name_english` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_cast_errors` | array
`_has_key_conflict` | boolean
`_quality_errors` | array
`_quarantine_timestamp` | timestamp
`_quality_run_id` | string

## quarantine/batch/products

Champ | Type Spark
---|---
`product_id` | string
`product_category_name` | string
`product_name_lenght` | integer
`product_description_lenght` | integer
`product_photos_qty` | integer
`product_weight_g` | double
`product_length_cm` | double
`product_height_cm` | double
`product_width_cm` | double
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_raw_product_name_lenght` | string
`_raw_product_description_lenght` | string
`_raw_product_photos_qty` | string
`_raw_product_weight_g` | string
`_raw_product_length_cm` | string
`_raw_product_height_cm` | string
`_raw_product_width_cm` | string
`_cast_errors` | array
`_has_key_conflict` | boolean
`_quality_errors` | array
`_quarantine_timestamp` | timestamp
`_quality_run_id` | string

## quarantine/batch/sellers

Champ | Type Spark
---|---
`seller_id` | string
`seller_zip_code_prefix` | string
`seller_city` | string
`seller_state` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_cast_errors` | array
`_has_key_conflict` | boolean
`_quality_errors` | array
`_quarantine_timestamp` | timestamp
`_quality_run_id` | string

## quarantine/reconciliation/event_conflicts

Champ | Type Spark
---|---
`event_id` | string
`order_id` | string
`event_type` | string
`event_time` | timestamp
`order_status` | string
`customer_id` | string
`estimated_delivery_date` | timestamp
`event_hash` | string
`seen_in_batch` | boolean
`seen_in_stream` | boolean
`_reconciled_at` | timestamp
`existing_event_hash` | string
`_quality_error` | string

## quarantine/streaming/orders_events

Champ | Type Spark
---|---
`key` | binary
`value` | binary
`topic` | string
`partition` | integer
`offset` | long
`timestamp` | timestamp
`timestampType` | integer
`headers` | array
`_kafka_key` | string
`_raw_payload` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_nifi_ingestion_timestamp` | string
`_ingestion_timestamp` | timestamp
`event_id` | string
`event_type` | string
`_raw_event_time` | string
`schema_version` | integer
`source` | string
`order_id` | string
`order_status` | string
`customer_id` | string
`_raw_estimated_delivery_date` | string
`_corrupt_record` | string
`event_time` | timestamp
`estimated_delivery_date` | timestamp
`_quality_errors` | array
`_event_hash` | string
`_quarantine_timestamp` | timestamp
`_silver_batch_id` | integer

## silver/batch/customers

Champ | Type Spark
---|---
`customer_id` | string
`customer_unique_id` | string
`customer_zip_code_prefix` | string
`customer_city` | string
`customer_state` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_silver_timestamp` | timestamp
`_quality_run_id` | string

## silver/batch/geolocation

Champ | Type Spark
---|---
`geolocation_zip_code_prefix` | string
`geolocation_lat` | double
`geolocation_lng` | double
`geolocation_city` | string
`geolocation_state` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_silver_timestamp` | timestamp
`_quality_run_id` | string

## silver/batch/order_items

Champ | Type Spark
---|---
`order_id` | string
`order_item_id` | integer
`product_id` | string
`seller_id` | string
`shipping_limit_date` | timestamp
`price` | decimal(12,2)
`freight_value` | decimal(12,2)
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_silver_timestamp` | timestamp
`_quality_run_id` | string

## silver/batch/order_payments

Champ | Type Spark
---|---
`order_id` | string
`payment_sequential` | integer
`payment_type` | string
`payment_installments` | integer
`payment_value` | decimal(12,2)
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_silver_timestamp` | timestamp
`_quality_run_id` | string

## silver/batch/order_reviews

Champ | Type Spark
---|---
`review_id` | string
`order_id` | string
`review_score` | integer
`review_comment_title` | string
`review_comment_message` | string
`review_creation_date` | timestamp
`review_answer_timestamp` | timestamp
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_silver_timestamp` | timestamp
`_quality_run_id` | string

## silver/batch/orders

Champ | Type Spark
---|---
`order_id` | string
`customer_id` | string
`order_status` | string
`order_purchase_timestamp` | timestamp
`order_approved_at` | timestamp
`order_delivered_carrier_date` | timestamp
`order_delivered_customer_date` | timestamp
`order_estimated_delivery_date` | timestamp
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_silver_timestamp` | timestamp
`_quality_run_id` | string

## silver/batch/product_category_translation

Champ | Type Spark
---|---
`product_category_name` | string
`product_category_name_english` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_silver_timestamp` | timestamp
`_quality_run_id` | string

## silver/batch/products

Champ | Type Spark
---|---
`product_id` | string
`product_category_name` | string
`product_name_lenght` | integer
`product_description_lenght` | integer
`product_photos_qty` | integer
`product_weight_g` | double
`product_length_cm` | double
`product_height_cm` | double
`product_width_cm` | double
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_silver_timestamp` | timestamp
`_quality_run_id` | string

## silver/batch/sellers

Champ | Type Spark
---|---
`seller_id` | string
`seller_zip_code_prefix` | string
`seller_city` | string
`seller_state` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_ingestion_timestamp` | timestamp
`_source_file_hash` | string
`_silver_timestamp` | timestamp
`_quality_run_id` | string

## silver/streaming/orders_events

Champ | Type Spark
---|---
`event_id` | string
`topic` | string
`partition` | integer
`offset` | long
`timestamp` | timestamp
`timestampType` | integer
`_kafka_key` | string
`_raw_payload` | string
`_source` | string
`_source_file` | string
`_ingestion_mode` | string
`_nifi_ingestion_timestamp` | string
`_ingestion_timestamp` | timestamp
`event_type` | string
`schema_version` | integer
`source` | string
`order_id` | string
`order_status` | string
`customer_id` | string
`event_time` | timestamp
`estimated_delivery_date` | timestamp
`_event_hash` | string
`_silver_timestamp` | timestamp
`_silver_batch_id` | integer

## PostgreSQL

Table | Colonne | Type
---|---|---
analytics.cube_logistics|year|integer
analytics.cube_logistics|month|integer
analytics.cube_logistics|customer_state|text
analytics.cube_logistics|grouping_level|bigint
analytics.cube_logistics|total_orders|bigint
analytics.cube_logistics|delivered_orders|bigint
analytics.cube_logistics|canceled_orders|bigint
analytics.cube_logistics|evaluable_deliveries|bigint
analytics.cube_logistics|late_orders|bigint
analytics.cube_logistics|late_delivery_rate_pct|double precision
analytics.cube_logistics|avg_delivery_days|double precision
analytics.cube_logistics|avg_transport_days|double precision
analytics.cube_logistics|avg_preparation_days|double precision
analytics.cube_logistics|avg_review_score|double precision
analytics.cube_logistics|_gold_timestamp|timestamp with time zone
analytics.cube_logistics|_published_at|timestamp with time zone
analytics.cube_sales|year|integer
analytics.cube_sales|month|integer
analytics.cube_sales|customer_state|text
analytics.cube_sales|product_category_name_english|text
analytics.cube_sales|grouping_level|bigint
analytics.cube_sales|total_items|bigint
analytics.cube_sales|distinct_orders|bigint
analytics.cube_sales|distinct_sellers|bigint
analytics.cube_sales|total_product_value|numeric
analytics.cube_sales|total_freight_value|numeric
analytics.cube_sales|total_ordered_value|numeric
analytics.cube_sales|avg_item_price|numeric
analytics.cube_sales|_gold_timestamp|timestamp with time zone
analytics.cube_sales|_published_at|timestamp with time zone
analytics.daily_demand|date|date
analytics.daily_demand|date_id|integer
analytics.daily_demand|year|integer
analytics.daily_demand|month|integer
analytics.daily_demand|day_of_week|integer
analytics.daily_demand|is_weekend|boolean
analytics.daily_demand|order_count|bigint
analytics.daily_demand|item_count|bigint
analytics.daily_demand|total_product_value|numeric
analytics.daily_demand|canceled_orders|bigint
analytics.daily_demand|_gold_timestamp|timestamp with time zone
analytics.daily_demand|_published_at|timestamp with time zone
analytics.logistics_kpis|total_orders|bigint
analytics.logistics_kpis|delivered_orders|bigint
analytics.logistics_kpis|canceled_orders|bigint
analytics.logistics_kpis|evaluable_deliveries|bigint
analytics.logistics_kpis|late_orders|bigint
analytics.logistics_kpis|late_delivery_rate_pct|double precision
analytics.logistics_kpis|delivery_rate_pct|double precision
analytics.logistics_kpis|cancellation_rate_pct|double precision
analytics.logistics_kpis|avg_delivery_days|double precision
analytics.logistics_kpis|avg_review_score|double precision
analytics.logistics_kpis|total_product_value|numeric
analytics.logistics_kpis|total_freight_value|numeric
analytics.logistics_kpis|total_payment_value|numeric
analytics.logistics_kpis|_gold_timestamp|timestamp with time zone
analytics.logistics_kpis|_published_at|timestamp with time zone
analytics.regional_performance|customer_state|text
analytics.regional_performance|customer_city|text
analytics.regional_performance|total_orders|bigint
analytics.regional_performance|delivered_orders|bigint
analytics.regional_performance|evaluable_deliveries|bigint
analytics.regional_performance|late_orders|bigint
analytics.regional_performance|late_delivery_rate_pct|double precision
analytics.regional_performance|avg_delivery_days|double precision
analytics.regional_performance|total_product_value|numeric
analytics.regional_performance|_gold_timestamp|timestamp with time zone
analytics.regional_performance|_published_at|timestamp with time zone
analytics.route_performance|seller_state|text
analytics.route_performance|customer_state|text
analytics.route_performance|total_routes|bigint
analytics.route_performance|distinct_orders|bigint
analytics.route_performance|known_distances|bigint
analytics.route_performance|evaluable_deliveries|bigint
analytics.route_performance|late_routes|bigint
analytics.route_performance|avg_distance_km|double precision
analytics.route_performance|avg_delivery_days|double precision
analytics.route_performance|late_rate_pct|double precision
analytics.route_performance|_gold_timestamp|timestamp with time zone
analytics.route_performance|_published_at|timestamp with time zone
analytics.seller_scores|seller_id|text
analytics.seller_scores|seller_zip_code_prefix|text
analytics.seller_scores|seller_city|text
analytics.seller_scores|seller_state|text
analytics.seller_scores|_gold_timestamp|timestamp with time zone
analytics.seller_scores|total_orders|bigint
analytics.seller_scores|total_items|bigint
analytics.seller_scores|total_product_value|numeric
analytics.seller_scores|total_freight_value|numeric
analytics.seller_scores|delivered_orders|bigint
analytics.seller_scores|canceled_orders|bigint
analytics.seller_scores|evaluable_deliveries|bigint
analytics.seller_scores|late_orders|bigint
analytics.seller_scores|late_rate|double precision
analytics.seller_scores|delivery_rate|double precision
analytics.seller_scores|avg_delivery_days|double precision
analytics.seller_scores|avg_review_score|double precision
analytics.seller_scores|review_observations|bigint
analytics.seller_scores|avg_preparation_days|double precision
analytics.seller_scores|preparation_observations|bigint
analytics.seller_scores|multi_seller_orders|bigint
analytics.seller_scores|on_time_score|double precision
analytics.seller_scores|delivery_score|double precision
analytics.seller_scores|satisfaction_score|double precision
analytics.seller_scores|preparation_score|double precision
analytics.seller_scores|is_eligible|boolean
analytics.seller_scores|seller_score|double precision
analytics.seller_scores|seller_category|text
analytics.seller_scores|late_rate_pct|double precision
analytics.seller_scores|delivery_rate_pct|double precision
analytics.seller_scores|_scoring_timestamp|timestamp with time zone
analytics.seller_scores|_published_at|timestamp with time zone
intelligence.detected_anomalies|window_start|timestamp with time zone
intelligence.detected_anomalies|window_end|timestamp with time zone
intelligence.detected_anomalies|event_count|bigint
intelligence.detected_anomalies|baseline_count|bigint
intelligence.detected_anomalies|baseline_mean|double precision
intelligence.detected_anomalies|baseline_stddev|double precision
intelligence.detected_anomalies|z_score|double precision
intelligence.detected_anomalies|is_anomaly|boolean
intelligence.detected_anomalies|anomaly_type|text
intelligence.detected_anomalies|anomaly_id|text
intelligence.detected_anomalies|_detected_at|timestamp with time zone
intelligence.detected_anomalies|_batch_id|integer
intelligence.detected_anomalies|_published_at|timestamp with time zone
intelligence.recommendations|entity_type|text
intelligence.recommendations|entity_id|text
intelligence.recommendations|rule_id|text
intelligence.recommendations|priority|text
intelligence.recommendations|metric_name|text
intelligence.recommendations|metric_value|double precision
intelligence.recommendations|recommended_action|text
intelligence.recommendations|recommendation_id|text
intelligence.recommendations|status|text
intelligence.recommendations|_generated_at|timestamp with time zone
intelligence.recommendations|_published_at|timestamp with time zone
monitoring.event_flow|received_at|timestamp with time zone
monitoring.event_flow|event_type|text
monitoring.event_flow|events|bigint
monitoring.event_flow|last_event_time|timestamp with time zone
monitoring.event_flow|_published_at|timestamp with time zone
monitoring.quality|dataset|text
monitoring.quality|bronze|bigint
monitoring.quality|silver|bigint
monitoring.quality|rejected|bigint
monitoring.quality|duplicates|bigint
monitoring.quality|passed|boolean
monitoring.quality|published_at|timestamp with time zone
monitoring.stream_metrics|window_start|timestamp with time zone
monitoring.stream_metrics|window_end|timestamp with time zone
monitoring.stream_metrics|event_count|bigint
monitoring.stream_metrics|baseline_count|bigint
monitoring.stream_metrics|baseline_mean|double precision
monitoring.stream_metrics|baseline_stddev|double precision
monitoring.stream_metrics|z_score|double precision
monitoring.stream_metrics|is_anomaly|boolean
monitoring.stream_metrics|anomaly_type|text
monitoring.stream_metrics|anomaly_id|text
monitoring.stream_metrics|_detected_at|timestamp with time zone
monitoring.stream_metrics|_batch_id|integer
monitoring.stream_metrics|_published_at|timestamp with time zone
predictions.delay_predictions|order_id|text
predictions.delay_predictions|order_purchase_timestamp|timestamp with time zone
predictions.delay_predictions|customer_state|text
predictions.delay_predictions|actual_is_late|integer
predictions.delay_predictions|predicted_is_late|integer
predictions.delay_predictions|late_probability|double precision
predictions.delay_predictions|model_run_id|text
predictions.delay_predictions|decision_threshold|double precision
predictions.delay_predictions|_prediction_timestamp|timestamp with time zone
predictions.delay_predictions|_published_at|timestamp with time zone
predictions.delivery_predictions|order_id|text
predictions.delivery_predictions|order_purchase_timestamp|timestamp with time zone
predictions.delivery_predictions|customer_state|text
predictions.delivery_predictions|estimated_delivery_days|double precision
predictions.delivery_predictions|actual_delivery_days|double precision
predictions.delivery_predictions|predicted_delivery_days|double precision
predictions.delivery_predictions|absolute_error_days|double precision
predictions.delivery_predictions|model_run_id|text
predictions.delivery_predictions|_prediction_timestamp|timestamp with time zone
predictions.delivery_predictions|_published_at|timestamp with time zone
predictions.demand_forecasts|forecast_date|date
predictions.demand_forecasts|horizon_day|bigint
predictions.demand_forecasts|predicted_orders|bigint
predictions.demand_forecasts|forecast_origin|date
predictions.demand_forecasts|forecast_method|text
predictions.demand_forecasts|model_run_id|text
predictions.demand_forecasts|_forecast_timestamp|timestamp with time zone
predictions.demand_forecasts|_published_at|timestamp with time zone
