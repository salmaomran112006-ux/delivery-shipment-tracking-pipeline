import os
import shutil

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg, bround, col, count,
    sum as spark_sum, when
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType
)

# ==========================================
# 1. CREATE SPARK SESSION
# ==========================================

spark = (
    SparkSession.builder
    .appName("ShipmentStructuredStreaming")
    .master("local[*]")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==========================================
# 2. DEFINE SCHEMA
# ==========================================

schema = StructType([
    StructField("shipment_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("weight_kg", DoubleType(), True),
    StructField("delivery_hours", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("event_time", StringType(), True)
])

# ==========================================
# 3. STREAMING INPUT
# ==========================================

stream_dir = "data/stream_input"
checkpoint_path = "output/stream_console_checkpoint"

if not os.path.isdir(stream_dir):
    raise FileNotFoundError("Streaming input folder not found!")

files = [
    f for f in os.listdir(stream_dir)
    if f.lower().endswith(".csv")
]

print("\n========== STREAMING INPUT FILES ==========")
print("Number of CSV files:", len(files))

for file in sorted(files):
    print(file)

if not files:
    raise FileNotFoundError("No CSV files found!")

# ==========================================
# 4. RESET DEMO CHECKPOINT
# ==========================================

if os.path.exists(checkpoint_path):
    shutil.rmtree(checkpoint_path)

os.makedirs("output", exist_ok=True)

# ==========================================
# 5. READ STREAM
# ==========================================

stream_df = (
    spark.readStream
    .schema(schema)
    .option("header", "true")
    .option("maxFilesPerTrigger", 1)
    .csv(stream_dir)
)

# ==========================================
# 6. DETECT DELAYED SHIPMENTS
# ==========================================

scored_df = stream_df.withColumn(
    "is_delayed_flag",
    when(col("delivery_hours") > 120.0, 1).otherwise(0)
)

# ==========================================
# 7. AGGREGATE BY CITY
# ==========================================

agg_df = (
    scored_df
    .groupBy("city")
    .agg(
        count("*").alias("shipments_count"),
        bround(avg("delivery_hours"), 2)
            .alias("avg_delivery_hours"),
        spark_sum("is_delayed_flag")
            .alias("delayed_shipments")
    )
)

# ==========================================
# 8. WRITE RESULTS TO CONSOLE
# ==========================================

print("\n========== STARTING STRUCTURED STREAMING ==========")

query = (
    agg_df.writeStream
    .format("console")
    .outputMode("complete")
    .option("truncate", "false")
    .option("numRows", 50)
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

print("\n========== STREAMING FINISHED ==========")
print("All Streaming Batches Completed!")

spark.stop()