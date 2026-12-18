import csv
import os
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

spark = (
    SparkSession.builder
    .appName("ShipmentBatchSQL")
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

raw_df = spark.read.option("header", True).schema(schema).csv("data/batch/shipments_batch.csv")

clean_df = raw_df.dropna(
    subset=["city", "distance_km", "weight_kg", "delivery_hours", "status"]
).filter(
    (raw_df.distance_km > 0) & (raw_df.weight_kg > 0) & (raw_df.delivery_hours > 0)
)

clean_df.createOrReplaceTempView("shipments_view")
business_queries = [
    ("Q1: Distance vs Delivery Hours & Delay Rate", """
        SELECT
            CASE
                WHEN distance_km < 500 THEN 'Short (<500 km)'
                WHEN distance_km BETWEEN 500 AND 1500 THEN 'Medium (500-1500 km)'
                ELSE 'Long (>1500 km)'
            END AS distance_band,
            COUNT(*) AS total_shipments,
            ROUND(AVG(delivery_hours), 2) AS avg_delivery_hours,
            ROUND(AVG(CASE WHEN delivery_hours > 120.0 THEN 1.0 ELSE 0.0 END) * 100, 2) AS delay_rate_pct
        FROM shipments_view
        GROUP BY
            CASE
                WHEN distance_km < 500 THEN 'Short (<500 km)'
                WHEN distance_km BETWEEN 500 AND 1500 THEN 'Medium (500-1500 km)'
                ELSE 'Long (>1500 km)'
            END
        ORDER BY avg_delivery_hours DESC
    """),
    ("Q2: Weight vs Delivery Hours", """
        SELECT
            CASE
                WHEN weight_kg <= 10 THEN 'Light (<=10 kg)'
                WHEN weight_kg <= 25 THEN 'Medium (10-25 kg)'
                ELSE 'Heavy (>25 kg)'
            END AS weight_band,
            COUNT(*) AS total_shipments,
            ROUND(AVG(weight_kg), 2) AS avg_weight_kg,
            ROUND(AVG(delivery_hours), 2) AS avg_delivery_hours
        FROM shipments_view
        GROUP BY
            CASE
                WHEN weight_kg <= 10 THEN 'Light (<=10 kg)'
                WHEN weight_kg <= 25 THEN 'Medium (10-25 kg)'
                ELSE 'Heavy (>25 kg)'
            END
        ORDER BY avg_delivery_hours DESC
    """),
    ("Q3: Status vs Delivery Hours & Delayed Count", """
        SELECT
            status,
            COUNT(*) AS total_shipments,
            ROUND(AVG(delivery_hours), 2) AS avg_delivery_hours,
            SUM(CASE WHEN delivery_hours > 120.0 THEN 1 ELSE 0 END) AS delayed_shipments
        FROM shipments_view
        GROUP BY status
        ORDER BY total_shipments DESC
    """),
    ("Q4: City Distance, Weight & Delivery Hours", """
        SELECT
            city,
            COUNT(*) AS total_shipments,
            ROUND(AVG(distance_km), 2) AS avg_distance_km,
            ROUND(AVG(weight_kg), 2) AS avg_weight_kg,
            ROUND(AVG(delivery_hours), 2) AS avg_delivery_hours
        FROM shipments_view
        GROUP BY city
        ORDER BY avg_delivery_hours DESC
        LIMIT 10
    """),
    ("Q5: Delayed Short & Light Shipments by City", """
        SELECT
            city,
            COUNT(*) AS small_short_delayed_count,
            ROUND(AVG(delivery_hours), 2) AS avg_delivery_hours
        FROM shipments_view
        WHERE distance_km < 500 AND weight_kg <= 10 AND delivery_hours > 120.0
        GROUP BY city
        ORDER BY small_short_delayed_count DESC
        LIMIT 10
    """),
    ("Q6: Trend Over Time (event_time)", """
        SELECT
            SUBSTRING(event_time, 1, 7) AS period_ym,
            COUNT(*) AS total_shipments,
            ROUND(AVG(delivery_hours), 2) AS avg_delivery_hours,
            SUM(CASE WHEN delivery_hours > 120.0 THEN 1 ELSE 0 END) AS delayed_shipments
        FROM shipments_view
        WHERE event_time IS NOT NULL AND event_time != ''
        GROUP BY SUBSTRING(event_time, 1, 7)
        ORDER BY period_ym
        LIMIT 15
    """),
    ("Q7: Top 10 Cities by Delay Rate (>= 100 Shipments)", """
        SELECT
            city,
            COUNT(*) AS total_shipments,
            SUM(CASE WHEN delivery_hours > 120.0 THEN 1 ELSE 0 END) AS delayed_shipments,
            ROUND(
                SUM(CASE WHEN delivery_hours > 120.0 THEN 1.0 ELSE 0.0 END) * 100.0 / COUNT(*),
                2
            ) AS delay_rate_pct
        FROM shipments_view
        GROUP BY city
        HAVING COUNT(*) >= 100
        ORDER BY delay_rate_pct DESC
        LIMIT 10
    """),
]

for title, sql_query in business_queries:
    print(f"\n=== {title} ===")
    spark.sql(sql_query).show(truncate=False)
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