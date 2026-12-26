
import sys
from pathlib import Path

import mlflow
import mlflow.spark

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array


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


def add_class_weights(train):

    counts = {
        int(row["is_late"]): row["count"]

        for row in train.groupBy("is_late")
        .count().collect()
    }

    assert 0 in counts and 1 in counts

    total = counts[0] + counts[1]

    weight_0 = total / (2 * counts[0])

    weight_1 = total / (2 * counts[1])

    print(f"Class 0 weight: {weight_0}")
    print(f"Class 1 weight: {weight_1}")

    return train.withColumn(
        "class_weight",

        F.when(
            F.col("is_late") == 1,
            F.lit(weight_1)
        ).otherwise(
            F.lit(weight_0)
        )
    )


def evaluate(predictions):

    row = predictions.agg(

        F.sum(
            F.when(
                (F.col("is_late") == 1)
                & (F.col("prediction") == 1),
                1
            ).otherwise(0)
        ).alias("tp"),

        F.sum(
            F.when(
                (F.col("is_late") == 0)
                & (F.col("prediction") == 0),
                1
            ).otherwise(0)
        ).alias("tn"),

        F.sum(
            F.when(
                (F.col("is_late") == 0)
                & (F.col("prediction") == 1),
                1
            ).otherwise(0)
        ).alias("fp"),

        F.sum(
            F.when(
                (F.col("is_late") == 1)
                & (F.col("prediction") == 0),
                1
            ).otherwise(0)
        ).alias("fn")

    ).first()

    tp, tn, fp, fn = (
        row["tp"], row["tn"],
        row["fp"], row["fn"]
    )

    precision = (
        tp / (tp + fp) if tp + fp else 0.0
    )

    recall = (
        tp / (tp + fn) if tp + fn else 0.0
    )

    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall else 0.0
    )

    roc_auc = BinaryClassificationEvaluator(
        labelCol="is_late",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC"
    ).evaluate(predictions)

    pr_auc = BinaryClassificationEvaluator(
        labelCol="is_late",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderPR"
    ).evaluate(predictions)

    return {
        "accuracy": (tp + tn) / (tp + tn + fp + fn),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "roc_auc": roc_auc,
        "pr_auc": pr_auc,
        "tp": tp,
        "tn": tn,
        "fp": fp,
        "fn": fn
    }


def apply_threshold(df, threshold):

    return df.withColumn(
        "prediction",
        (
            F.col("late_probability") >= threshold
        ).cast("double")
    )


def main():

    spark = (
        SparkSession.builder
        .appName("DeliveryDelayClassifier")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        config = load_config()

        configure_mlflow("SupplyChain-Delay-Classification")

        features = load_features(spark)

        train, validation, test = temporal_split(features)

        train = add_class_weights(train).persist()

        params = {
            "numTrees": 40,
            "maxDepth": 6,
            "maxBins": 32,
            "seed": 42
        }

        classifier = RandomForestClassifier(
            labelCol="is_late",
            featuresCol="features",
            weightCol="class_weight",
            **params
        )

        pipeline = Pipeline(
            stages=build_preprocessing(config)
            + [classifier]
        )

        with mlflow.start_run(
            run_name="random_forest_delay"
        ) as run:

            mlflow.log_params(params)

            mlflow.log_param(
                "class_weighting", "balanced"
            )

            mlflow.log_param(
                "split_strategy", "temporal"
            )

            print("\n===== TRAINING CLASSIFIER =====")

            model = pipeline.fit(train)

            validation_predictions = (
                model.transform(validation)
                .withColumn(
                    "late_probability",
                    vector_to_array("probability")[1]
                )
                .persist()
            )

            best_threshold = 0.5

            best_f1 = -1.0

            print("\n===== THRESHOLD SELECTION =====")

            for threshold in [
                0.3, 0.4, 0.5, 0.6, 0.7
            ]:

                candidate = apply_threshold(
                    validation_predictions,
                    threshold
                )

                metrics = evaluate(candidate)

                print(
                    f"Threshold={threshold} "
                    f"F1={metrics['f1']:.4f} "
                    f"Recall={metrics['recall']:.4f}"
                )

                if metrics["f1"] > best_f1:

                    best_f1 = metrics["f1"]

                    best_threshold = threshold

            validation_predictions.unpersist()

            mlflow.log_param(
                "decision_threshold",
                best_threshold
            )

            mlflow.log_metric(
                "validation_f1",
                best_f1
            )

            predictions = (
                model.transform(test)
                .withColumn(
                    "late_probability",
                    vector_to_array("probability")[1]
                )
            )

            predictions = apply_threshold(
                predictions,
                best_threshold
            ).persist()

            metrics = evaluate(predictions)

            print("\n===== CLASSIFICATION TEST METRICS =====")

            for name, value in metrics.items():

                print(f"{name}: {value:.4f}")

            mlflow.log_metrics({
                f"test_{name}": float(value)

                for name, value in metrics.items()
            })

            baseline_accuracy = test.agg(
                F.avg(
                    (F.col("is_late") == 0)
                    .cast("double")
                ).alias("accuracy")
            ).first()["accuracy"]

            mlflow.log_metrics({
                "baseline_accuracy": baseline_accuracy,
                "baseline_recall": 0.0,
                "baseline_f1": 0.0
            })

            print(
                f"Baseline accuracy: {baseline_accuracy:.4f}"
            )

            print(
                f"Selected threshold: {best_threshold}"
            )

            # Persist the selected threshold inside the model.
            model.stages[-1].setThresholds([
                1.0 - best_threshold,
                best_threshold
            ])

            MODEL_PATH.mkdir(
                parents=True, exist_ok=True
            )

            model.write().overwrite().save(
                str(MODEL_PATH / "delay_classifier")
            )

            mlflow.spark.log_model(
                spark_model=model,
                artifact_path="model",
                registered_model_name=(
                    "supply_chain_delay_classifier"
                ),
                dfs_tmpdir="/tmp/mlflow-spark"
            )

            output = predictions.select(
                "order_id",
                "order_purchase_timestamp",
                "customer_state",
                F.col("is_late")
                .cast("int").alias("actual_is_late"),

                F.col("prediction")
                .cast("int").alias("predicted_is_late"),

                "late_probability"
            ).withColumn(
                "model_run_id",
                F.lit(run.info.run_id)
            ).withColumn(
                "decision_threshold",
                F.lit(best_threshold)
            )

            save_predictions(
                output,
                "delay_predictions"
            )

            predictions.unpersist()

            train.unpersist()

            print(
                "\nCLASSIFICATION COMPLETED SUCCESSFULLY"
            )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
