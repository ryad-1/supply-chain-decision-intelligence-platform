import os

from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("PostgreSQLConnectionTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

jdbc_url = (
    f"jdbc:postgresql://postgres:5432/"
    f"{os.environ['POSTGRES_DB']}"
)

properties = {
    "user": os.environ["POSTGRES_USER"],
    "password": os.environ["POSTGRES_PASSWORD"],
    "driver": "org.postgresql.Driver",
}

try:
    # Test de lecture PostgreSQL
    result = spark.read.jdbc(
        url=jdbc_url,
        table="(SELECT 1 AS connection_test) AS test",
        properties=properties,
    )

    assert result.first()["connection_test"] == 1

    print("POSTGRESQL READ TEST PASSED")

    # Test d'écriture PostgreSQL
    test_df = spark.createDataFrame(
        [(1, "Spark JDBC connection successful")],
        ["id", "message"],
    )

    test_df.write.jdbc(
        url=jdbc_url,
        table="monitoring.connection_test",
        mode="overwrite",
        properties=properties,
    )

    # Vérification des données écrites
    saved_df = spark.read.jdbc(
        url=jdbc_url,
        table="monitoring.connection_test",
        properties=properties,
    )

    saved_df.show(truncate=False)

    assert saved_df.count() == 1
    assert saved_df.first()["id"] == 1
    assert (
        saved_df.first()["message"]
        == "Spark JDBC connection successful"
    )

    print("POSTGRESQL WRITE TEST PASSED")
    print("ALL JDBC CONNECTION TESTS PASSED")

finally:
    spark.stop()