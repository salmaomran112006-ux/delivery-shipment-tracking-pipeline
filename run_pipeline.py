import os
import subprocess
import sys

scripts = [
    ("Step 1: Batch Processing & Spark SQL", "01_batch_sql.py"),
    ("Step 2: Spark ML Training & Evaluation", "02_train_ml.py"),
    ("Step 3: Real-Time Micro-Batch Streaming", "03_streaming.py"),
]

if not os.path.exists("data/batch/shipments_batch.csv"):
    scripts.insert(0, ("Step 0: Preparing Real Dataset", "prepare_real_data.py"))

python_exe = sys.executable

print("=== Starting End-to-End Big Data Pipeline ===\n")

for title, script in scripts:
    print(f"\n{'=' * 55}")
    print(f"Running {title} ({script})...")
    print(f"{'=' * 55}\n")

    result = subprocess.run([python_exe, script])
    if result.returncode != 0:
        print(f"\n[ERROR] Pipeline stopped because {script} failed with exit code {result.returncode}.")
        sys.exit(result.returncode)

print("\n=== End-to-End Big Data Pipeline Completed Successfully! ===")