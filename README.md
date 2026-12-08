# Delivery & Shipment Tracking Pipeline

End-to-end Big Data pipeline built with **PySpark** (without Apache Airflow), covering batch analytics with Spark SQL, delayed shipment prediction with Spark ML, and real-time shipment monitoring.

## Project Structure

* `generate_data.py`: Generates batch shipment data (`data/batch/shipments_batch.csv`) and streaming CSV files (`data/stream_input/`).
* `01_batch_sql.py`: Reads batch data with an explicit schema, cleans missing/invalid values, runs Spark SQL queries (overall and per-city statistics), and saves cleaned data (`output/clean_shipments.parquet` and `output/clean_shipments.csv`).
* `02_train_ml.py`: Builds a Spark ML `Pipeline` (`StringIndexer`, `VectorAssembler`, `RandomForestClassifier`) to predict delayed shipments (`is_delayed`) and evaluates accuracy.
* `03_streaming.py`: Monitors incoming CSV files in `data/stream_input/` and computes per-city shipment statistics across polling cycles.

## How to Run

```bash
python generate_data.py
python 01_batch_sql.py
python 02_train_ml.py
python 03_streaming.py