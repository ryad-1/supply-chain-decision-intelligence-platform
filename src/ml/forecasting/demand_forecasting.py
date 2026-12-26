
from pathlib import Path
from datetime import date, timedelta
import math

import mlflow
import mlflow.spark

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor


ROOT = Path(__file__).resolve().parents[3]
GOLD = ROOT / "data/gold"

FEATURES = [
    "lag_1",
    "lag_7",
    "lag_14",
    "rolling_mean_7",
    "rolling_mean_14",
    "day_of_week",
    "month"
]


def build_features(demand):

    window = Window.orderBy("date")

    return (
        demand
        .withColumn("lag_1", F.lag("order_count", 1).over(window))
        .withColumn("lag_7", F.lag("order_count", 7).over(window))
        .withColumn("lag_14", F.lag("order_count", 14).over(window))
        .withColumn(
            "rolling_mean_7",
            F.avg("order_count").over(
                window.rowsBetween(-7, -1)
            )
        )
        .withColumn(
            "rolling_mean_14",
            F.avg("order_count").over(
                window.rowsBetween(-14, -1)
            )
        )
        .withColumn("day_of_week", F.dayofweek("date"))
        .withColumn("month", F.month("date"))
        .dropna(subset=FEATURES)
    )


def build_pipeline():

    return Pipeline(stages=[
        VectorAssembler(
            inputCols=FEATURES,
            outputCol="features"
        ),
        RandomForestRegressor(
            featuresCol="features",
            labelCol="order_count",
            numTrees=40,
            maxDepth=5,
            seed=42
        )
    ])


def forecast_recursive(spark, model, history, last_date):

    values = list(history)
    forecasts = []

    for step in range(1, 8):

        date = last_date + timedelta(days=step)

        row = [(
            float(values[-1]),
            float(values[-7]),
            float(values[-14]),
            float(sum(values[-7:]) / 7),
            float(sum(values[-14:]) / 14),
            float((date.weekday() + 1) % 7 + 1),
            float(date.month)
        )]

        frame = spark.createDataFrame(row, FEATURES)

        prediction = model.transform(frame).select(
            "prediction"
        ).first()["prediction"]

        prediction = max(0, round(prediction))

        forecasts.append((date, step, prediction))

        values.append(prediction)

    return forecasts


def main():

    spark = (
        SparkSession.builder
        .appName("DemandForecasting")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        demand = spark.read.format("delta").load(
            str(GOLD / "analytics/daily_demand")
        )

        # Exclude the last potentially incomplete day.
        last_day = demand.agg(F.max("date")).first()[0]

        demand = demand.filter(F.col("date") < last_day)

        features = build_features(demand).persist()

        rows = demand.orderBy("date").collect()

        # Select on the preceding week, never on the reported test week.
        if len(rows) < 35:
            raise ValueError("Insufficient history for two recursive holdouts")
        history_rows = rows[:-7]
        test_rows = rows[-7:]

        cutoff = test_rows[0]["date"]

        train = features.filter(F.col("date") < cutoff)

        mlflow.set_tracking_uri("http://mlflow:5000")
        mlflow.set_experiment("SupplyChain-Demand-Forecasting")

        with mlflow.start_run(
            run_name="random_forest_demand"
        ) as run:

            mlflow.log_params({
                "numTrees": 40,
                "maxDepth": 5,
                "forecast_horizon": 7,
                "evaluation": "recursive_validation_then_test"
            })

            validation_model = build_pipeline().fit(
                train.filter(F.col("date") < rows[-14]["date"])
            )
            past = [float(r["order_count"]) for r in rows[:-14]]
            validation = [r["order_count"] for r in rows[-14:-7]]
            candidate = forecast_recursive(
                spark, validation_model, past, rows[-15]["date"]
            )
            rf_mae = sum(abs(r[2] - y) for r, y in zip(candidate, validation)) / 7
            naive_mae = sum(abs(p - y) for p, y in zip(past[-7:], validation)) / 7
            use_rf = rf_mae < naive_mae
            mlflow.log_metrics({"validation_rf_mae": rf_mae,
                                "validation_naive_mae": naive_mae})
            # Olist has very sparse September/October coverage. Also report
            # two fixed, earlier weekly origins without using them for selection.
            for origin in (date(2018, 7, 15), date(2018, 8, 12)):
                available = [r for r in rows if r["date"] <= origin]
                target = [r["order_count"] for r in rows
                          if origin < r["date"] <= origin + timedelta(days=7)]
                if len(available) < 35 or len(target) != 7 or origin >= rows[-21]["date"]:
                    continue
                backtest = build_pipeline().fit(train.filter(F.col("date") <= origin))
                series = [float(r["order_count"]) for r in available]
                forecast = forecast_recursive(spark, backtest, series, origin)
                prefix = origin.strftime("backtest_%Y%m%d")
                mlflow.log_metrics({
                    prefix + "_rf_mae": sum(abs(p[2]-y) for p,y in zip(forecast,target))/7,
                    prefix + "_naive_mae": sum(abs(p-y) for p,y in zip(series[-7:],target))/7
                })
            model = build_pipeline().fit(train)

            history = [
                float(row["order_count"])
                for row in history_rows
            ]

            test_forecasts = forecast_recursive(
                spark,
                model,
                history,
                history_rows[-1]["date"]
            )

            actual = [
                float(row["order_count"])
                for row in test_rows
            ]

            predicted = [
                row[2] for row in test_forecasts
            ]

            baseline = history[-7:]

            def metrics(predictions):

                errors = [
                    p - a
                    for p, a in zip(predictions, actual)
                ]

                return {
                    "mae": sum(abs(e) for e in errors) / 7,
                    "rmse": math.sqrt(
                        sum(e * e for e in errors) / 7
                    )
                }

            model_metrics = metrics(predicted)
            baseline_metrics = metrics(baseline)

            print("\n===== FORECAST EVALUATION =====")
            print("Random Forest:", model_metrics)
            print("Seasonal naive:", baseline_metrics)

            mlflow.log_metrics({
                "test_mae": model_metrics["mae"],
                "test_rmse": model_metrics["rmse"],
                "baseline_mae": baseline_metrics["mae"],
                "baseline_rmse": baseline_metrics["rmse"]
            })

            # Retrain after evaluation on all complete days.
            final_model = build_pipeline().fit(features)

            selected = model_metrics if use_rf else baseline_metrics
            mlflow.log_metric("selected_test_mae", selected["mae"])

            method = (
                "random_forest"
                if use_rf
                else "seasonal_naive"
            )

            mlflow.log_param("selected_method", method)

            full_history = [
                float(row["order_count"])
                for row in rows
            ]

            last_date = rows[-1]["date"]

            if use_rf:

                forecasts = forecast_recursive(
                    spark,
                    final_model,
                    full_history,
                    last_date
                )

            else:

                forecasts = [
                    (
                        last_date + timedelta(days=i),
                        i,
                        int(full_history[-7:][i - 1])
                    )
                    for i in range(1, 8)
                ]

            output = spark.createDataFrame(
                forecasts,
                ["forecast_date", "horizon_day", "predicted_orders"]
            ).withColumn(
                "forecast_origin", F.lit(last_date)
            ).withColumn(
                "forecast_method", F.lit(method)
            ).withColumn(
                "model_run_id", F.lit(run.info.run_id)
            ).withColumn(
                "_forecast_timestamp", F.current_timestamp()
            )

            output.write.format("delta").mode(
                "overwrite"
            ).option(
                "overwriteSchema", "true"
            ).save(
                str(GOLD / "predictions/demand_forecasts")
            )

            final_model.write().overwrite().save(
                str(ROOT / "models/demand_forecaster")
            )

            mlflow.spark.log_model(
                spark_model=final_model,
                artifact_path="model",
                registered_model_name="supply_chain_demand_forecaster",
                dfs_tmpdir="/tmp/mlflow-spark"
            )

            print("\n===== SEVEN DAY FORECAST =====")

            output.orderBy("forecast_date").show(
                truncate=False
            )

            features.unpersist()

            print("\nDEMAND FORECASTING COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
