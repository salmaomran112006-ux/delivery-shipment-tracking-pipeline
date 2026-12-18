import glob
import os
import time
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, bround, col, count, sum as spark_sum, when

spark = (
    SparkSession.builder
    .appName("ShipmentStreaming")
    .master("local[*]")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

stream_candidates = [
    "data/stream_input/shipments_stream_*.csv",
    "stream_data/shipments_stream_*.csv",
    "output/stream_data/shipments_stream_*.csv",
    "shipments_stream_*.csv",
]

stream_files = []
for pattern in stream_candidates:
    matches = sorted(glob.glob(pattern))
    if matches:
        stream_files = matches
        break

if not stream_files:
    raise FileNotFoundError(
        "No shipments_stream_*.csv files found. Expected them in data/stream_input/."
    )

model_path = "output/rf_model"
ml_model = None
if os.path.exists(model_path):
    try:
        ml_model = PipelineModel.load(model_path)
    except Exception:
        ml_model = None

print(f"Found {len(stream_files)} streaming micro-batch files. Starting real-time simulation...")

for idx, file_path in enumerate(stream_files, start=1):
    batch_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(file_path)
    )

    if "delivery_hours" in batch_df.columns:
        scored_df = batch_df.withColumn(
            "is_delayed_flag",
            when(col("delivery_hours") > 120.0, 1).otherwise(0),
        )
    else:
        scored_df = batch_df.withColumn(
            "is_delayed_flag",
            when(col("status") == "Delayed", 1).otherwise(0),
        )

    if ml_model is not None:
        try:
            scored_df = ml_model.transform(scored_df)
        except Exception:
            pass

    agg_df = (
        scored_df.groupBy("city")
        .agg(
            count("*").cast("int").alias("shipments_count"),
            bround(avg("delivery_hours"), 2).alias("avg_delivery_hours"),
            spark_sum("is_delayed_flag").cast("int").alias("delayed_shipments"),
        )
        .orderBy(col("shipments_count").desc(), col("city").asc())
        .limit(10)
    )

    print(f"\n=== Micro-Batch #{idx} | File: {os.path.basename(file_path)} ===")
    agg_df.show(truncate=False)
    time.sleep(0.5)

print("Finished processing all streaming batches.")
spark.stop()