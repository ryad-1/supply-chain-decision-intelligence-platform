from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SupplyChainDeltaTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\n===== SPARK SESSION =====")
print("Spark version:", spark.version)
print("Spark master:", spark.sparkContext.master)

data = [
    ("TEST-001", "created"),
    ("TEST-002", "approved"),
    ("TEST-003", "delivered"),
]

df = spark.createDataFrame(
    data,
    ["order_id", "order_status"]
)

path = "/tmp/supply_chain_delta_test"

print("\n===== WRITE DELTA =====")

df.write.format("delta").mode("overwrite").save(path)

print("\n===== READ DELTA =====")

delta_df = spark.read.format("delta").load(path)

delta_df.show(truncate=False)

assert delta_df.count() == 3

print("\n===== DELTA HISTORY =====")

spark.sql(
    f"DESCRIBE HISTORY delta.`{path}`"
).select(
    "version",
    "timestamp",
    "operation"
).show(truncate=False)

print("\nDELTA TEST SUCCESSFUL")

spark.stop()