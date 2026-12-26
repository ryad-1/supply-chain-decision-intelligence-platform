BEGIN;
CREATE OR REPLACE VIEW monitoring.sc_dags AS
 SELECT d.*,extract(epoch FROM coalesce(end_date,now())-start_date) seconds
 FROM monitoring.sc_state,jsonb_to_recordset(doc->'dag') d(dag_id text,run_id text,state text,start_date timestamptz,end_date timestamptz);
CREATE OR REPLACE VIEW monitoring.sc_gx AS
 SELECT g.* FROM monitoring.sc_state,jsonb_to_recordset(doc->'rules')
 g(checked timestamptz,dataset text,rule text,field text,passed boolean,errors bigint,rule_index int);
CREATE OR REPLACE VIEW monitoring.sc_events AS
 SELECT e.* FROM monitoring.sc_state,jsonb_to_recordset(doc->'events')
 e(received timestamptz,business_time timestamptz,event_type text,part_processed timestamptz,part int,"position" bigint,latency float8);
CREATE OR REPLACE VIEW monitoring.sc_offsets AS
 SELECT to_timestamp(ts/1000.0) checked,batch,part,"position" FROM monitoring.sc_state,jsonb_to_recordset(doc->'offsets')
 o(ts bigint,batch int,part int,"position" bigint);
CREATE OR REPLACE VIEW monitoring.sc_runs AS
 SELECT model,run_id,version,to_timestamp(started/1000.0) trained,(ended-started)/1000.0 seconds,status,
 params->>'selected_method' method,metrics,
 (metrics->>'test_accuracy')::float8 accuracy,(metrics->>'test_f1')::float8 f1,
 (metrics->>'test_precision')::float8 AS precision_score,(metrics->>'test_recall')::float8 recall,
 (metrics->>'test_roc_auc')::float8 roc_auc,(metrics->>'test_pr_auc')::float8 pr_auc,
 (metrics->>'test_mae')::float8 mae,(metrics->>'test_rmse')::float8 rmse,(metrics->>'test_r2')::float8 r2,
 coalesce(metrics->>'baseline_mean_mae',metrics->>'baseline_mae')::float8 baseline_mae,
 (metrics->>'baseline_accuracy')::float8 baseline_accuracy,(metrics->>'baseline_estimated_mae')::float8 promise_mae,
 (metrics->>'selected_test_mae')::float8 selected_mae
 FROM monitoring.sc_state,jsonb_to_recordset(doc->'runs')
 m(model text,run_id text,version int,started bigint,ended bigint,status text,params jsonb,metrics jsonb);
CREATE OR REPLACE VIEW monitoring.sc_ops AS
 SELECT rule_id,priority,metric_name,metric_value,recommended_action,status FROM intelligence.recommendations WHERE rule_id='ORDER_SPIKE';
CREATE OR REPLACE VIEW monitoring.sc_publications AS
 SELECT 'Retards' source,max(_prediction_timestamp) generated,max(_published_at) published,count(*) volume FROM predictions.delay_predictions
 UNION ALL SELECT 'Durées',max(_prediction_timestamp),max(_published_at),count(*) FROM predictions.delivery_predictions
 UNION ALL SELECT 'Prévisions',max(_forecast_timestamp),max(_published_at),count(*) FROM predictions.demand_forecasts
 UNION ALL SELECT 'Flux',max(_detected_at),max(_published_at),count(*) FROM monitoring.stream_metrics
 UNION ALL SELECT 'Recommandations',max(_generated_at),max(_published_at),count(*) FROM intelligence.recommendations;
CREATE OR REPLACE VIEW analytics.sc_activity AS
 SELECT *,date_trunc('month',order_purchase_timestamp)::date AS month_start,
 'BR-'||customer_state AS iso,
 CASE WHEN delivery_days IS NULL THEN 'Non mesuré' WHEN delivery_days<3 THEN '01 · <3 j'
 WHEN delivery_days<7 THEN '02 · 3–7 j' WHEN delivery_days<14 THEN '03 · 7–14 j'
 WHEN delivery_days<21 THEN '04 · 14–21 j' WHEN delivery_days<30 THEN '05 · 21–30 j' ELSE '06 · 30 j +' END AS duration_band
 FROM analytics.sc_orders;
CREATE OR REPLACE VIEW analytics.sc_categories AS
 SELECT make_date(year::int,month::int,1) AS month_start,customer_state,
 coalesce(product_category_name_english,'Non renseigné') category,total_product_value,total_items
 FROM analytics.cube_sales WHERE grouping_level=0;
CREATE OR REPLACE VIEW analytics.sc_sellers AS
 SELECT *,CASE WHEN seller_score IS NULL THEN 'Non éligible' ELSE
 lpad((floor(seller_score/5)*5)::int::text,3,'0')||' pts' END score_band FROM analytics.seller_scores;
CREATE OR REPLACE VIEW analytics.sc_risk AS SELECT * FROM analytics.sc_sellers WHERE seller_category='AT_RISK';
CREATE OR REPLACE VIEW analytics.sc_top AS SELECT * FROM analytics.sc_sellers WHERE is_eligible;
CREATE OR REPLACE VIEW analytics.sc_routes AS SELECT *,seller_state||' → '||customer_state AS route
 FROM analytics.route_performance WHERE evaluable_deliveries>=100;
CREATE OR REPLACE VIEW analytics.sc_regions AS
 SELECT customer_state,sum(evaluable_deliveries) evaluated, sum(late_orders) late,
 100.0*sum(late_orders)/nullif(sum(evaluable_deliveries),0) rate
 FROM analytics.regional_performance GROUP BY 1 HAVING sum(evaluable_deliveries)>=100;
CREATE OR REPLACE VIEW analytics.sc_priority AS SELECT * FROM intelligence.recommendations WHERE priority='HIGH';
CREATE OR REPLACE VIEW analytics.sc_test AS
 SELECT c.order_id,c.customer_state,c.order_purchase_timestamp,c.actual_is_late,c.predicted_is_late,c.late_probability,
 round(floor(c.late_probability*20)*5)::int AS risk_band,
 'Réel '||c.actual_is_late::int AS observed,'Prédit '||c.predicted_is_late::int AS predicted,
 r.actual_delivery_days,r.predicted_delivery_days,r.absolute_error_days,
 floor(r.actual_delivery_days)::int AS actual_day,
 r.predicted_delivery_days-r.actual_delivery_days AS residual,
 floor((r.predicted_delivery_days-r.actual_delivery_days)/2)*2 AS error_band
 FROM predictions.delay_predictions c JOIN predictions.delivery_predictions r USING(order_id);
CREATE OR REPLACE VIEW analytics.sc_curves AS
 WITH bins AS (SELECT late_probability,sum(actual_is_late) pos,sum(1-actual_is_late) neg FROM analytics.sc_test GROUP BY 1),
 c AS (SELECT sum(pos) OVER w tp,sum(neg) OVER w fp,sum(pos) OVER () p,sum(neg) OVER () n FROM bins
 WINDOW w AS (ORDER BY late_probability DESC))
 SELECT round(100*fp/n)::int fpr,round(100*tp/p)::int sensitivity,100*tp/p recall,100*tp/(tp+fp) precision_score FROM c;
CREATE OR REPLACE VIEW analytics.sc_metrics AS
 WITH current_runs AS (
 SELECT model_run_id,min(order_purchase_timestamp)::date first_day,max(order_purchase_timestamp)::date last_day,count(*) test_size FROM predictions.delay_predictions GROUP BY 1
 UNION ALL SELECT model_run_id,min(order_purchase_timestamp)::date,max(order_purchase_timestamp)::date,count(*) FROM predictions.delivery_predictions GROUP BY 1
 UNION ALL SELECT model_run_id,max(forecast_origin)::date-6,max(forecast_origin)::date,7 FROM predictions.demand_forecasts GROUP BY 1)
 SELECT r.*,first_day,last_day,test_size,coalesce(method,'random_forest') selected_method,
 'Random Forest · MLlib' AS algorithm FROM monitoring.sc_runs r JOIN current_runs ON run_id=model_run_id;
CREATE OR REPLACE VIEW analytics.sc_origins AS
 SELECT v.* FROM analytics.sc_metrics r CROSS JOIN LATERAL (VALUES
 ('2018-07-15',(metrics->>'backtest_20180715_rf_mae')::float8,(metrics->>'backtest_20180715_naive_mae')::float8),
 ('2018-08-12',(metrics->>'backtest_20180812_rf_mae')::float8,(metrics->>'backtest_20180812_naive_mae')::float8),
 ((first_day-8)::text,(metrics->>'validation_rf_mae')::float8,(metrics->>'validation_naive_mae')::float8),
 ((first_day-1)::text,mae,baseline_mae)) v(origin,forest,seasonal)
 WHERE model='Demand-Forecasting' AND forest IS NOT NULL;
CREATE OR REPLACE VIEW analytics.sc_demand AS
 SELECT coalesce(d.date,f.forecast_date) AS day,d.order_count,f.predicted_orders,f.horizon_day,
 abs(f.predicted_orders-d.order_count) AS error_orders
 FROM analytics.daily_demand d FULL JOIN predictions.demand_forecasts f ON d.date=f.forecast_date
 WHERE coalesce(d.date,f.forecast_date)>=(SELECT min(forecast_date)-35 FROM predictions.demand_forecasts);
CREATE OR REPLACE VIEW analytics.sc_horizon AS
 SELECT f.forecast_date,f.horizon_day,f.predicted_orders,d.order_count,abs(f.predicted_orders-d.order_count) AS error_orders,
 a.order_count AS test_actual,b.order_count AS seasonal_test,abs(a.order_count-b.order_count) seasonal_error
 FROM predictions.demand_forecasts f LEFT JOIN analytics.daily_demand d ON d.date=f.forecast_date
 LEFT JOIN analytics.daily_demand a ON a.date=f.forecast_origin::date-7+f.horizon_day::int
 LEFT JOIN analytics.daily_demand b ON b.date=a.date-7;
GRANT SELECT ON monitoring.sc_dags,monitoring.sc_gx,monitoring.sc_events,monitoring.sc_offsets,monitoring.sc_runs,monitoring.sc_ops,monitoring.sc_publications TO sc_monitor;
GRANT SELECT ON analytics.sc_activity,analytics.sc_categories,analytics.sc_sellers,analytics.sc_risk,analytics.sc_top,analytics.sc_routes,analytics.sc_regions,analytics.sc_priority,analytics.sc_test,analytics.sc_curves,analytics.sc_metrics,analytics.sc_origins,analytics.sc_demand,analytics.sc_horizon TO superset_reader;
COMMIT;
