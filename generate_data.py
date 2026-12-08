import os
from datetime import datetime, timedelta
import numpy as np
import pandas as pd

os.makedirs("data/batch", exist_ok=True)
os.makedirs("data/stream_input", exist_ok=True)

np.random.seed(42)

cities = ["Cairo", "Giza", "Alexandria", "Mansoura", "Aswan"]

def make_shipments(n_rows: int, start_id: int, base_time: datetime) -> pd.DataFrame:
    city_arr = np.random.choice(cities, size=n_rows, p=[0.30, 0.20, 0.20, 0.15, 0.15])
    distance_arr = np.round(np.random.uniform(10.0, 750.0, size=n_rows), 2)
    weight_arr = np.round(np.random.uniform(0.5, 50.0, size=n_rows), 2)

    base_hours = (distance_arr / 45.0) + (weight_arr * 0.08) + np.random.normal(0, 2.0, size=n_rows)
    delivery_hours_arr = np.round(np.clip(base_hours, 1.0, None), 2)

    status_arr = np.where(
        delivery_hours_arr > 18.0,
        "Delayed",
        np.random.choice(["Delivered", "In_Transit"], size=n_rows, p=[0.85, 0.15])
    )

    times = [
        (base_time + timedelta(minutes=int(i * 3))).strftime("%Y-%m-%d %H:%M:%S")
        for i in range(n_rows)
    ]

    df = pd.DataFrame({
        "shipment_id": [f"SHP{start_id + i}" for i in range(n_rows)],
        "city": city_arr,
        "distance_km": distance_arr,
        "weight_kg": weight_arr,
        "delivery_hours": delivery_hours_arr,
        "status": status_arr,
        "event_time": times,
    })

    null_indices = np.random.choice(n_rows, size=max(5, n_rows // 50), replace=False)
    df.loc[null_indices[: len(null_indices) // 2], "delivery_hours"] = np.nan
    df.loc[null_indices[len(null_indices) // 2 :], "city"] = None

    return df

batch_df = make_shipments(2000, start_id=1000, base_time=datetime(2026, 12, 1, 8, 0, 0))
batch_df.to_csv("data/batch/shipments_batch.csv", index=False)

stream_1 = make_shipments(50, start_id=5000, base_time=datetime(2026, 12, 9, 9, 0, 0))
stream_2 = make_shipments(50, start_id=5100, base_time=datetime(2026, 12, 9, 9, 30, 0))

stream_1.to_csv("data/stream_input/shipments_stream_1.csv", index=False)
stream_2.to_csv("data/stream_input/shipments_stream_2.csv", index=False)

print("Done! Generated batch and initial stream CSV files.")