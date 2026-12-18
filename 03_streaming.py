import glob
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

spark = (
    SparkSession.builder
    .appName("ShipmentRealTimeStreaming")
    .master("local[*]")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("shipment_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("weight_kg", DoubleType(), True),
    StructField("delivery_hours", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("event_time", StringType(), True),
])

stream_dir = "data/stream_input"
stream_files = sorted(glob.glob(os.path.join(stream_dir, "*.csv")))

if not stream_files:
    raise FileNotFoundError(f"No streaming CSV files found in '{stream_dir}'")

print(f"Spark UI available at: {spark.sparkContext.uiWebUrl}")
print(f"Found {len(stream_files)} streaming micro-batch files. Starting real-time simulation...\n")

cumulative_df = None

for idx, file_path in enumerate(stream_files, start=1):
    batch_df = (
        spark.read
        .option("header", True)
        .schema(schema)
        .csv(file_path)
        .dropna(subset=["city", "delivery_hours"])
        .withColumn("is_delayed", F.when(F.col("delivery_hours") > 120.0, 1).otherwise(0))
    )

    cumulative_df = batch_df if cumulative_df is None else cumulative_df.unionByName(batch_df)
    cumulative_df.createOrReplaceTempView("streaming_shipments")

    print(f"=== Micro-Batch #{idx} | File: {os.path.basename(file_path)} ===")
    spark.sql("""
        SELECT
            city,
            COUNT(*) AS shipments_count,
            ROUND(AVG(delivery_hours), 2) AS avg_delivery_hours,
            SUM(is_delayed) AS delayed_shipments
        FROM streaming_shipments
        GROUP BY city
        ORDER BY shipments_count DESC
        LIMIT 10
    """).show(truncate=False)

    time.sleep(2)

print("Finished processing all streaming batches.")
spark.stop()