
import sys
from pathlib import Path

import mlflow
import mlflow.spark

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark.ml import Pipeline
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator


sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1])
)

from common import (
    load_config,
    load_features,
    configure_mlflow,
    temporal_split,
    build_preprocessing,
    save_predictions,
    MODEL_PATH
)


def evaluate(df, prediction_column="prediction"):

    return {

        metric: RegressionEvaluator(
            labelCol="delivery_days",
            predictionCol=prediction_column,
            metricName=metric
        ).evaluate(df)

        for metric in ["mae", "rmse", "r2"]
    }


def main():

    spark = (
        SparkSession.builder
        .appName("DeliveryTimeRegressor")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        config = load_config()

        configure_mlflow(
            "SupplyChain-Delivery-Regression"
        )

        features = load_features(spark)

        train, validation, test = temporal_split(features)

        train = train.persist()

        params = {
            "numTrees": 40,
            "maxDepth": 6,
            "maxBins": 32,
            "seed": 42
        }

        regressor = RandomForestRegressor(
            labelCol="delivery_days",
            featuresCol="features",
            **params
        )

        pipeline = Pipeline(
            stages=build_preprocessing(config)
            + [regressor]
        )

        with mlflow.start_run(
            run_name="random_forest_delivery"
        ) as run:

            mlflow.log_params(params)

            mlflow.log_param(
                "split_strategy", "temporal"
            )

            print("\n===== TRAINING REGRESSOR =====")

            model = pipeline.fit(train)

            validation_predictions = (
                model.transform(validation).persist()
            )

            validation_metrics = evaluate(
                validation_predictions
            )

            mlflow.log_metrics({
                f"validation_{name}": value

                for name, value
                in validation_metrics.items()
            })

            validation_predictions.unpersist()

            predictions = (
                model.transform(test).persist()
            )

            metrics = evaluate(predictions)

            print("\n===== REGRESSION TEST METRICS =====")

            for name, value in metrics.items():

                print(f"{name}: {value:.4f}")

            mlflow.log_metrics({
                f"test_{name}": value

                for name, value in metrics.items()
            })

            train_mean = train.agg(
                F.avg("delivery_days")
                .alias("mean_days")
            ).first()["mean_days"]

            baseline = test.withColumn(
                "baseline_prediction",
                F.lit(train_mean)
            )

            baseline_metrics = evaluate(
                baseline,
                "baseline_prediction"
            )

            estimated_metrics = evaluate(
                test,
                "estimated_delivery_days"
            )

            print("\n===== BASELINE COMPARISON =====")

            print(
                f"Mean baseline MAE: "
                f"{baseline_metrics['mae']:.4f}"
            )

            print(
                f"Estimated date MAE: "
                f"{estimated_metrics['mae']:.4f}"
            )

            print(
                f"Random Forest MAE: "
                f"{metrics['mae']:.4f}"
            )

            mlflow.log_metrics({
                f"baseline_mean_{name}": value

                for name, value
                in baseline_metrics.items()
            })

            mlflow.log_metrics({
                f"baseline_estimated_{name}": value

                for name, value
                in estimated_metrics.items()
            })

            MODEL_PATH.mkdir(
                parents=True, exist_ok=True
            )

            model.write().overwrite().save(
                str(MODEL_PATH / "delivery_regressor")
            )

            mlflow.spark.log_model(
                spark_model=model,
                artifact_path="model",
                registered_model_name=(
                    "supply_chain_delivery_regressor"
                ),
                dfs_tmpdir="/tmp/mlflow-spark"
            )

            output = predictions.select(
                "order_id",
                "order_purchase_timestamp",
                "customer_state",
                "estimated_delivery_days",

                F.col("delivery_days")
                .alias("actual_delivery_days"),

                F.round("prediction", 2)
                .alias("predicted_delivery_days"),

                F.round(
                    F.abs(
                        F.col("prediction")
                        - F.col("delivery_days")
                    ),
                    2
                ).alias("absolute_error_days")
            ).withColumn(
                "model_run_id",
                F.lit(run.info.run_id)
            )

            save_predictions(
                output,
                "delivery_predictions"
            )

            predictions.unpersist()

            train.unpersist()

            print(
                "\nREGRESSION COMPLETED SUCCESSFULLY"
            )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
