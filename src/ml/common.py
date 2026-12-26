
import json
from pathlib import Path

import mlflow

from pyspark.sql import functions as F

from pyspark.ml.feature import (
    StringIndexer,
    OneHotEncoder,
    VectorAssembler
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

FEATURE_PATH = (
    PROJECT_ROOT / "data/gold/features/delivery_features"
)

PREDICTION_PATH = (
    PROJECT_ROOT / "data/gold/predictions"
)

MODEL_PATH = PROJECT_ROOT / "models"

CONFIG_PATH = (
    PROJECT_ROOT / "config/spark/ml_features.json"
)


def load_config():

    with open(CONFIG_PATH, encoding="utf-8") as file:

        return json.load(file)


def configure_mlflow(experiment_name):

    mlflow.set_tracking_uri("http://mlflow:5000")

    mlflow.set_experiment(experiment_name)


def load_features(spark):

    return spark.read.format("delta").load(
        str(FEATURE_PATH)
    )


def temporal_split(df):

    timestamps = df.select(
        F.col("order_purchase_timestamp")
        .cast("long")
        .alias("purchase_epoch")
    )

    train_cutoff, test_cutoff = (
        timestamps.approxQuantile(
            "purchase_epoch",
            [0.70, 0.85],
            0.001
        )
    )

    purchase = F.col(
        "order_purchase_timestamp"
    ).cast("long")

    delivery = F.col(
        "order_delivered_customer_date"
    ).cast("long")

    train = df.filter(
        (purchase < train_cutoff)
        & (delivery < train_cutoff)
    )

    validation = df.filter(
        (purchase >= train_cutoff)
        & (purchase < test_cutoff)
        & (delivery < test_cutoff)
    )

    test = df.filter(
        purchase >= test_cutoff
    )

    print("\n===== TEMPORAL SPLIT =====")

    print(f"Train: {train.count()}")
    print(f"Validation: {validation.count()}")
    print(f"Test: {test.count()}")

    for name, dataset in [
        ("train", train),
        ("validation", validation),
        ("test", test)
    ]:

        print(name)

        dataset.agg(
            F.min("order_purchase_timestamp")
            .alias("first_purchase"),

            F.max("order_purchase_timestamp")
            .alias("last_purchase"),

            F.max("order_delivered_customer_date")
            .alias("last_delivery")
        ).show(truncate=False)

    return train, validation, test


def build_preprocessing(config):

    numeric = config["numeric_features"]

    categorical = config["categorical_features"]

    index_columns = [
        f"{column}_index"
        for column in categorical
    ]

    encoded_columns = [
        f"{column}_encoded"
        for column in categorical
    ]

    indexers = [

        StringIndexer(
            inputCol=column,
            outputCol=index_column,
            handleInvalid="keep"
        )

        for column, index_column
        in zip(categorical, index_columns)
    ]

    encoder = OneHotEncoder(
        inputCols=index_columns,
        outputCols=encoded_columns,
        handleInvalid="keep"
    )

    assembler = VectorAssembler(
        inputCols=numeric + encoded_columns,
        outputCol="features",
        handleInvalid="error"
    )

    return indexers + [encoder, assembler]


def save_predictions(df, name):

    df.withColumn(
        "_prediction_timestamp",
        F.current_timestamp()
    ).write.format("delta").mode(
        "overwrite"
    ).option(
        "overwriteSchema", "true"
    ).save(str(PREDICTION_PATH / name))
