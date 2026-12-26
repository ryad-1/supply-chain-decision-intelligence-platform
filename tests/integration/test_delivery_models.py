
from pathlib import Path

import mlflow

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel


PROJECT_ROOT = Path(__file__).resolve().parents[2]

GOLD_PATH = PROJECT_ROOT / "data/gold"

MODEL_PATH = PROJECT_ROOT / "models"


def main():

    spark = (
        SparkSession.builder
        .appName("DeliveryModelsTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        classification = spark.read.format("delta").load(
            str(
                GOLD_PATH
                / "predictions/delay_predictions"
            )
        )

        regression = spark.read.format("delta").load(
            str(
                GOLD_PATH
                / "predictions/delivery_predictions"
            )
        )

        print("\n===== PREDICTION COUNTS =====")

        classification_count = classification.count()

        regression_count = regression.count()

        print(
            f"Classification: {classification_count}"
        )

        print(
            f"Regression: {regression_count}"
        )

        assert classification_count > 0

        assert classification_count == regression_count

        for name, df in [
            ("classification", classification),
            ("regression", regression)
        ]:

            duplicates = (
                df.groupBy("order_id")
                .count()
                .filter(F.col("count") > 1)
                .count()
            )

            print(f"{name} duplicates: {duplicates}")

            assert duplicates == 0

        print("\n===== CLASSIFICATION VALIDITY =====")

        invalid = classification.filter(
            F.col("late_probability").isNull()
            | F.isnan("late_probability")
            | ~F.col("late_probability").between(0, 1)
            | F.col("predicted_is_late").isNull()
            | ~F.col("predicted_is_late").isin(0, 1)
        ).count()

        assert invalid == 0

        classification.groupBy(
            "actual_is_late",
            "predicted_is_late"
        ).count().show()

        print("\n===== REGRESSION VALIDITY =====")

        invalid = regression.filter(
            F.col("predicted_delivery_days").isNull()
            | F.isnan("predicted_delivery_days")
            | (F.col("predicted_delivery_days") < 0)
        ).count()

        assert invalid == 0

        regression.select(
            "actual_delivery_days",
            "predicted_delivery_days",
            "absolute_error_days"
        ).show(10)

        print("\n===== MODEL LOADING =====")

        classifier = PipelineModel.load(
            str(MODEL_PATH / "delay_classifier")
        )

        regressor = PipelineModel.load(
            str(MODEL_PATH / "delivery_regressor")
        )

        features = spark.read.format("delta").load(
            str(GOLD_PATH / "features/delivery_features")
        )

        sample = features.limit(10)

        assert classifier.transform(sample).count() == 10

        assert regressor.transform(sample).count() == 10

        print("Both models loaded successfully")

        print("\n===== MLFLOW REGISTRY =====")

        mlflow.set_tracking_uri("http://mlflow:5000")

        client = mlflow.MlflowClient()

        for name in [
            "supply_chain_delay_classifier",
            "supply_chain_delivery_regressor"
        ]:

            versions = client.search_model_versions(
                f"name = '{name}'"
            )

            assert len(versions) > 0

            print(
                f"{name}: {len(versions)} version(s)"
            )

        print("\n===== ALL DELIVERY MODEL TESTS PASSED =====")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
