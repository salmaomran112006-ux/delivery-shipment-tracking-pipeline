import csv
import os
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

spark = (
    SparkSession.builder
    .appName("ShipmentBatchSQL")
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

raw_df = spark.read.option("header", True).schema(schema).csv("data/batch/shipments_batch.csv")

clean_df = raw_df.dropna(
    subset=["city", "distance_km", "weight_kg", "delivery_hours", "status"]
).filter(
    (raw_df.distance_km > 0) & (raw_df.weight_kg > 0) & (raw_df.delivery_hours > 0)
)

clean_df.createOrReplaceTempView("shipments_view")

print("--- Overall Statistics ---")
spark.sql("""
    SELECT
        COUNT(*) AS total_shipments,
        ROUND(AVG(delivery_hours), 2) AS avg_delivery_hours,
        SUM(CASE WHEN delivery_hours > 120.0 THEN 1 ELSE 0 END) AS delayed_count
    FROM shipments_view
""").show()

print("--- Statistics by City (Top 15) ---")
spark.sql("""
    SELECT
        city,
        COUNT(*) AS total_shipments,
        ROUND(AVG(delivery_hours), 2) AS avg_delivery_hours
    FROM shipments_view
    GROUP BY city
    ORDER BY avg_delivery_hours DESC
    LIMIT 15
""").show()

os.makedirs("output", exist_ok=True)
clean_csv_path = "output/clean_shipments.csv"

rows = clean_df.collect()
with open(clean_csv_path, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(clean_df.columns)
    for r in rows:
        writer.writerow([r[col] for col in clean_df.columns])

print(f"Successfully saved {len(rows):,} clean rows to {clean_csv_path}!")

spark.stop()