# End-to-End Big Data Pipeline: Delivery & Shipment Tracking

An end-to-end Big Data processing pipeline built with **Apache Spark (PySpark)** covering **Batch Processing (Spark SQL)**, **Machine Learning (Spark ML)**, and **Real-Time Micro-Batch Streaming** on a real-world ~1M-row e-commerce logistics dataset.

---

## Dataset
- **Source:** E-Commerce Logistics & Shipment Dataset (`ecommerce_dataset_+1m.csv`, ~1,000,123 records across 51 cities).
- **Split:**
  - **Batch Dataset (`data/batch/shipments_batch.csv`):** ~998,123 historical shipment records.
  - **Streaming Input (`data/stream_input/`):** 2,000 records split into 4 micro-batch CSV files (`500` rows per file).
- **Key Features:** `shipment_id`, `city`, `distance_km`, `weight_kg`, `delivery_hours`, `status`, `event_time`.

---

## Project Architecture & Files
- **`prepare_real_data.py`**: Cleans raw dataset columns, standardizes schema, and splits data into batch and streaming folders.
- **`01_batch_sql.py`**: Loads batch shipment data into Spark, filters invalid/null records (`997,919` valid rows), runs Spark SQL analytical queries (overall metrics & top cities by average delivery time), and exports `output/clean_shipments.csv`.
- **`02_train_ml.py`**: Builds a Spark ML `Pipeline` (`StringIndexer`, `VectorAssembler`, `RandomForestClassifier` with `numTrees=30, maxBins=64`) to predict delayed shipments (`delivery_hours > 120.0`), achieving **64.36% accuracy** on an 80/20 train-test split.
- **`03_streaming.py`**: Simulates real-time micro-batch ingestion across incoming CSV batches, computing live cumulative shipment counts, average delivery hours, and delayed shipment totals per city using Spark SQL.
- **`run_pipeline.py`**: Orchestrates and runs the entire pipeline end-to-end in sequence.
- **`spark_ui.png`**: Screenshot of the Spark Web UI monitoring jobs, stages, and execution metrics.

---

## How to Run

### 1. Prerequisites
- Python 3.10+
- Java JDK 17+
- PySpark (`pip install pyspark`)

### 2. Prepare the Dataset (if `data/` is not generated yet)
Place the raw dataset inside `archive (3)/ecommerce_dataset_+1m.csv` and run:
```bash
python prepare_real_data.py
```
### 3. Run the End-to-End Pipeline
```bash
python run_pipeline.py
```