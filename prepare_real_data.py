import csv
import glob
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW_DIR = "archive (3)"
BATCH_FINAL_CSV = "data/batch/shipments_batch.csv"
STREAM_DIR = "data/stream_input"

os.makedirs(os.path.dirname(BATCH_FINAL_CSV), exist_ok=True)
os.makedirs(STREAM_DIR, exist_ok=True)

csv_files = sorted(glob.glob(os.path.join(RAW_DIR, "*.csv")))
if not csv_files:
    raise FileNotFoundError(f"No CSV file found inside '{RAW_DIR}'")

raw_file = max(csv_files, key=os.path.getsize)
print(f"Reading real dataset from: {raw_file}")

spark = (
    SparkSession.builder
    .appName("PrepareRealShipmentsData")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(raw_file)
)

mapped_df = raw_df.select(
    F.col("order_id").cast("string").alias("shipment_id"),
    F.trim(F.col("city").cast("string")).alias("city"),
    (F.col("shipping_cost_usd").cast("double") * F.lit(25.0)).alias("distance_km"),
    (F.col("quantity").cast("double") * F.lit(2.5)).alias("weight_kg"),
    (F.col("delivery_days").cast("double") * F.lit(24.0)).alias("delivery_hours"),
    F.trim(F.col("delivery_status").cast("string")).alias("status"),
    F.col("order_date").cast("string").alias("event_time"),
)

# Stream directly from raw CSV with Python csv module to avoid Hadoop winutils write issues
# while using Spark above to inspect & validate the schema/columns.
header_out = [
    "shipment_id",
    "city",
    "distance_km",
    "weight_kg",
    "delivery_hours",
    "status",
    "event_time",
]

stream_total = 2000
n_stream_files = 4
rows_per_stream = stream_total // n_stream_files

stream_writers = []
stream_files = []
for i in range(n_stream_files):
    path = os.path.join(STREAM_DIR, f"shipments_stream_{i + 1}.csv")
    f = open(path, "w", newline="", encoding="utf-8")
    w = csv.writer(f)
    w.writerow(header_out)
    stream_files.append(f)
    stream_writers.append(w)

batch_f = open(BATCH_FINAL_CSV, "w", newline="", encoding="utf-8")
batch_w = csv.writer(batch_f)
batch_w.writerow(header_out)

total_rows = 0
stream_written = 0
batch_written = 0

with open(raw_file, "r", newline="", encoding="utf-8") as src_f:
    reader = csv.DictReader(src_f)
    for row in reader:
        total_rows += 1
        try:
            dist = float(row["shipping_cost_usd"]) * 25.0 if row.get("shipping_cost_usd") not in (None, "") else ""
        except ValueError:
            dist = ""
        try:
            weight = float(row["quantity"]) * 2.5 if row.get("quantity") not in (None, "") else ""
        except ValueError:
            weight = ""
        try:
            hours = float(row["delivery_days"]) * 24.0 if row.get("delivery_days") not in (None, "") else ""
        except ValueError:
            hours = ""

        out_row = [
            (row.get("order_id") or "").strip(),
            (row.get("city") or "").strip(),
            dist,
            weight,
            hours,
            (row.get("delivery_status") or "").strip(),
            (row.get("order_date") or "").strip(),
        ]

        if stream_written < stream_total:
            bucket = stream_written // rows_per_stream
            stream_writers[bucket].writerow(out_row)
            stream_written += 1
        else:
            batch_w.writerow(out_row)
            batch_written += 1

for f in stream_files:
    f.close()
batch_f.close()

spark.stop()

print(f"Total processed rows: {total_rows:,}")
print(f"Batch rows saved: {batch_written:,} -> {BATCH_FINAL_CSV}")
print(f"Stream rows saved: {stream_written:,} across {n_stream_files} files in {STREAM_DIR}/")