import glob
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, round as spark_round
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

spark = (
    SparkSession.builder
    .appName("ShipmentRealTimeMonitor")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("shipment_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("weight_kg", DoubleType(), True),
    StructField("delivery_hours", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("event_time", StringType(), True),
])

stream_folder = "data/stream_input"
os.makedirs(stream_folder, exist_ok=True)
seen_files = set()

print("Starting real-time shipment folder monitoring (3 monitoring cycles)...")

for cycle in range(1, 4):
    current_files = sorted(glob.glob(os.path.join(stream_folder, "*.csv")))
    new_files = [f for f in current_files if f not in seen_files]

    if new_files:
        for f in new_files:
            seen_files.add(f)

        df = spark.read.option("header", True).schema(schema).csv(new_files)
        clean_df = df.dropna(subset=["city", "delivery_hours"])

        print(f"\n--- New Batch #{cycle} (new files: {len(new_files)}) ---")
        clean_df.groupBy("city").agg(
            count("*").alias("new_shipments"),
            spark_round(avg("delivery_hours"), 2).alias("avg_delivery_hours")
        ).orderBy("city").show()
    else:
        print(f"\n--- Cycle {cycle}: No new files currently ---")

    if cycle < 3:
        time.sleep(3)

print("Real-time data monitoring finished successfully!")
spark.stop()