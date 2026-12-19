import os
import sys
import shutil
import subprocess

# ==========================================
# 1. PROJECT DIRECTORY
# ==========================================

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

python_exe = sys.executable

print("\n==========================================")
print(" STARTING END-TO-END BIG DATA PIPELINE")
print("==========================================\n", flush=True)


# ==========================================
# 2. DEFINE SCRIPTS
# ==========================================

scripts = [
    ("Step 1: Batch Processing & Spark SQL", "01_batch_sql.py"),
    ("Step 2: Spark ML Training & Evaluation", "02_train_ml.py"),
    ("Step 3: Real-Time Structured Streaming", "03_streaming.py")
]


# ==========================================
# 3. CHECK FILES
# ==========================================

for description, script in scripts:
    script_path = os.path.join(PROJECT_DIR, script)

    if not os.path.isfile(script_path):
        raise FileNotFoundError(
            f"Required script not found: {script_path}"
        )


# ==========================================
# 4. RUN BATCH SQL AND SPARK ML
# ==========================================

for description, script in scripts[:2]:

    print("\n" + "=" * 65, flush=True)
    print(f"Running {description} ({script})...", flush=True)
    print("=" * 65 + "\n", flush=True)

    result = subprocess.run(
        [python_exe, "-u", script],
        cwd=PROJECT_DIR,
        check=False
    )

    if result.returncode != 0:
        print(f"\nERROR: {script} failed!", flush=True)
        sys.exit(result.returncode)

    print(f"\nSUCCESS: {script} completed!", flush=True)


# ==========================================
# 5. RESET DEMO STREAMING CHECKPOINT
# ==========================================

print("\n========== RESETTING STREAMING DEMO ==========", flush=True)

checkpoint_path = os.path.join(
    PROJECT_DIR,
    "output",
    "stream_checkpoint_demo"
)

if os.path.exists(checkpoint_path):
    shutil.rmtree(checkpoint_path)
    print("Demo checkpoint reset successfully!", flush=True)
else:
    print("No previous demo checkpoint found.", flush=True)


# ==========================================
# 6. RUN STRUCTURED STREAMING
# ==========================================

description, script = scripts[2]

print("\n" + "=" * 65, flush=True)
print(f"Running {description} ({script})...", flush=True)
print("=" * 65 + "\n", flush=True)

result = subprocess.run(
    [python_exe, "-u", script],
    cwd=PROJECT_DIR,
    check=False
)

if result.returncode != 0:
    print(f"\nERROR: {script} failed!", flush=True)
    sys.exit(result.returncode)


# ==========================================
# 7. PIPELINE COMPLETED
# ==========================================

print("\n" + "=" * 65, flush=True)
print("END-TO-END BIG DATA PIPELINE COMPLETED SUCCESSFULLY!")
print("=" * 65, flush=True)