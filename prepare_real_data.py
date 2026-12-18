import csv
import glob
import os

RAW_DIR = "archive (3)"
BATCH_FINAL_CSV = "data/batch/shipments_batch.csv"
STREAM_DIR = "data/stream_input"

os.makedirs(os.path.dirname(BATCH_FINAL_CSV), exist_ok=True)
os.makedirs(STREAM_DIR, exist_ok=True)

csv_files = sorted(glob.glob(os.path.join(RAW_DIR, "*.csv")))
if not csv_files:
    raise FileNotFoundError("No original CSV found")

raw_file = max(csv_files, key=os.path.getsize)
print("Reading:", raw_file)

header = [
    "shipment_id",
    "city",
    "distance_km",
    "weight_kg",
    "delivery_hours",
    "status",
    "event_time"
]

stream_total = 2000
stream_files = []

for i in range(4):
    f = open(
        os.path.join(STREAM_DIR, f"shipments_stream_{i+1}.csv"),
        "w", newline="", encoding="utf-8"
    )
    writer = csv.writer(f)
    writer.writerow(header)
    stream_files.append((f, writer))

batch_f = open(BATCH_FINAL_CSV, "w", newline="", encoding="utf-8")
batch_w = csv.writer(batch_f)
batch_w.writerow(header)

total = 0
batch_count = 0
stream_count = 0

with open(raw_file, "r", newline="", encoding="utf-8-sig") as src:
    reader = csv.DictReader(src)

    required = [
        "order_id", "city", "shipping_cost_usd",
        "quantity", "delivery_days",
        "delivery_status", "order_date"
    ]

    missing = [c for c in required if c not in reader.fieldnames]
    if missing:
        raise ValueError(f"Missing columns: {missing}")

    for row in reader:
        total += 1

        try:
            distance = float(row["shipping_cost_usd"] or 0) * 25
            weight = float(row["quantity"] or 0) * 2.5
            hours = float(row["delivery_days"] or 0) * 24
        except ValueError:
            continue

        output_row = [
            row["order_id"],
            row["city"],
            distance,
            weight,
            hours,
            row["delivery_status"],
            row["order_date"]
        ]

        if stream_count < stream_total:
            bucket = stream_count // 500
            stream_files[bucket][1].writerow(output_row)
            stream_count += 1
        else:
            batch_w.writerow(output_row)
            batch_count += 1

batch_f.close()

for f, writer in stream_files:
    f.close()

print("DATA PREPARATION COMPLETED")
print("Total rows:", total)
print("Batch rows:", batch_count)
print("Stream rows:", stream_count)