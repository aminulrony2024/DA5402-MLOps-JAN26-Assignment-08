"""
DA5402 A8 — Ray Pipeline: NYC Taxi Data Cleaning & Benchmarking
ray_clean.py
"""

import time
import psutil
import os
import json
import glob
import numpy as np
import pandas as pd
import ray
import ray.data

# ─────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────
DATA_DIR    = "/home/aminulrony2024/Desktop/Assignment_08/data"
RESULTS_DIR = "/home/aminulrony2024/Desktop/Assignment_08/results"
HEAD_IP   = "10.42.187.88"

os.makedirs(RESULTS_DIR, exist_ok=True)

# ─────────────────────────────────────────
# RESOURCE MONITOR
# ─────────────────────────────────────────
def get_resource_snapshot(stage):
    cpu = psutil.cpu_percent(interval=1)
    mem = psutil.virtual_memory()
    print(f"[RESOURCE][{stage}] CPU: {cpu}% | RAM used: {mem.used/1e9:.2f}GB / {mem.total/1e9:.2f}GB")
    return {
        "stage": stage,
        "cpu_utilization_pct": cpu,
        "memory_used_gb": round(mem.used/1e9, 2),
        "memory_capacity_gb": round(mem.total/1e9, 2)
    }

# ─────────────────────────────────────────
# RAY INIT
# ─────────────────────────────────────────
ray.init(address=f"{HEAD_IP}:6379")
print(f"Ray version:       {ray.__version__}")
print(f"Ray dashboard:     http://{HEAD_IP}:8265")
print(f"Cluster resources: {ray.cluster_resources()}")

snapshots = []

# ─────────────────────────────────────────
# STEP 1: INGESTION
# ─────────────────────────────────────────
print("\n=== STEP 1: INGESTION ===")
t_ingest_start = time.time()
snapshots.append(get_resource_snapshot("before_ingest"))

parquet_files = sorted(glob.glob(f"{DATA_DIR}/yellow_tripdata_*.parquet"))
print(f"Found {len(parquet_files)} parquet files")

trip_ds = ray.data.read_parquet(parquet_files)
print(f"Schema: {trip_ds.schema()}")

# Load zone lookup — small file, load on driver
zone_df = pd.read_csv(f"{DATA_DIR}/taxi_zone_lookup.csv")
zone_df["LocationID"] = zone_df["LocationID"].astype(int)
zone_df.columns = [c.strip() for c in zone_df.columns]
print(f"Loaded zone records: {len(zone_df):,}")

t_ingest_end = time.time()
ingestion_sec = t_ingest_end - t_ingest_start
print(f"Ingestion time: {ingestion_sec:.2f}s")
snapshots.append(get_resource_snapshot("after_ingest"))

# ─────────────────────────────────────────
# STEP 2: CLEANSING
# ─────────────────────────────────────────
print("\n=== STEP 2: CLEANSING ===")
t_clean_start = time.time()

REQUIRED_COLS = [
    "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "trip_distance", "fare_amount",
    "PULocationID", "DOLocationID", "passenger_count"
]

def clean_batch(batch: pd.DataFrame) -> pd.DataFrame:
    existing = [c for c in REQUIRED_COLS if c in batch.columns]
    batch = batch.dropna(subset=existing)
    batch = batch.drop_duplicates()
    if "trip_distance" in batch.columns:
        batch = batch[batch["trip_distance"] > 0]
    if "fare_amount" in batch.columns:
        batch = batch[batch["fare_amount"] > 0]
    if "passenger_count" in batch.columns:
        batch = batch[pd.to_numeric(batch["passenger_count"], errors="coerce").fillna(0) > 0]
    batch["pickup_dt"]  = pd.to_datetime(batch["tpep_pickup_datetime"], errors="coerce")
    batch["dropoff_dt"] = pd.to_datetime(batch["tpep_dropoff_datetime"], errors="coerce")
    batch = batch.dropna(subset=["pickup_dt", "dropoff_dt"])
    batch = batch[batch["dropoff_dt"] > batch["pickup_dt"]]
    batch["pickup_hour"] = batch["pickup_dt"].dt.hour
    batch["pickup_date"] = batch["pickup_dt"].dt.date.astype(str)
    return batch

cleaned_ds = trip_ds.map_batches(
    clean_batch, batch_format="pandas",
    num_cpus=2,
    batch_size=50000
)

# MATERIALIZE — critical to avoid recomputation
print('Materializing cleaned...')
cleaned_ds = cleaned_ds.materialize()
output_row_count = cleaned_ds.count()
print(f"Cleaned records: {output_row_count:,}")

t_clean_end = time.time()
cleaning_sec = t_clean_end - t_clean_start
print(f"Cleansing time: {cleaning_sec:.2f}s")
snapshots.append(get_resource_snapshot("after_clean"))

# ─────────────────────────────────────────
# STEP 3A: HEAVY JOIN
# ─────────────────────────────────────────
print("\n=== STEP 3A: HEAVY JOIN ===")
t_join_start = time.time()

pu_zone = zone_df[["LocationID", "Zone", "Borough"]].copy()
pu_zone.columns = ["PULocationID", "pickup_zone", "pickup_borough"]
do_zone = zone_df[["LocationID", "Zone", "Borough"]].copy()
do_zone.columns = ["DOLocationID", "dropoff_zone", "dropoff_borough"]

pu_ref = ray.put(pu_zone)
do_ref = ray.put(do_zone)

def join_zones(batch: pd.DataFrame) -> pd.DataFrame:
    pu = ray.get(pu_ref)
    do = ray.get(do_ref)
    batch["PULocationID"] = pd.to_numeric(batch["PULocationID"], errors="coerce").astype("Int64")
    batch["DOLocationID"] = pd.to_numeric(batch["DOLocationID"], errors="coerce").astype("Int64")
    pu = pu.copy(); pu["PULocationID"] = pu["PULocationID"].astype("Int64")
    do = do.copy(); do["DOLocationID"] = do["DOLocationID"].astype("Int64")
    batch = batch.merge(pu, on="PULocationID", how="left")
    batch = batch.merge(do, on="DOLocationID", how="left")
    return batch

joined_ds = cleaned_ds.map_batches(
    join_zones, batch_format="pandas",
    num_cpus=2,
    batch_size=50000
)

# MATERIALIZE
print('Materializing joined...')
joined_ds = joined_ds.materialize()
join_count = joined_ds.count()
print(f"Records after join: {join_count:,}")

t_join_end = time.time()
joining_sec = t_join_end - t_join_start
print(f"Join time: {joining_sec:.2f}s")
snapshots.append(get_resource_snapshot("after_join"))

# ─────────────────────────────────────────
# STEP 3B: UDF — AVERAGE SPEED (Python-native)
# ─────────────────────────────────────────
print("\n=== STEP 3B: PYTHON UDF — AVG SPEED (Python-native, no JVM) ===")
t_udf_start = time.time()

def compute_features(batch: pd.DataFrame) -> pd.DataFrame:
    """Python-native vectorized UDF — no JVM overhead."""
    duration_hrs = (batch["dropoff_dt"] - batch["pickup_dt"]).dt.total_seconds() / 3600.0
    speed = batch["trip_distance"] / duration_hrs.replace(0, np.nan)
    batch["avg_speed_mph"]      = speed.clip(upper=120.0).fillna(0.0)
    batch["trip_duration_mins"] = duration_hrs * 60.0
    batch["cost_per_mile"]      = np.where(
        batch["trip_distance"] > 0,
        batch["fare_amount"] / batch["trip_distance"], 0.0
    )
    return batch

transformed_ds = joined_ds.map_batches(
    compute_features, batch_format="pandas",
    num_cpus=2,
    batch_size=50000
)

# MATERIALIZE — prevents recomputation during export
print('Materializing transformed...')
transformed_ds = transformed_ds.materialize()
t_udf_end = time.time()
transformation_sec = t_udf_end - t_udf_start
print(f"UDF time: {transformation_sec:.2f}s  ← Python-native, no JVM overhead")
snapshots.append(get_resource_snapshot("after_udf"))

# Aggregation on 10% sample
print("\nAggregating...")
sample_df = transformed_ds.random_sample(fraction=0.1).to_pandas()
speed_by_hour = sample_df.groupby(["pickup_hour", "pickup_borough"]).agg(
    mean_speed_mph=("avg_speed_mph", "mean"),
    mean_duration_mins=("trip_duration_mins", "mean"),
    mean_fare=("fare_amount", "mean"),
    trip_count=("fare_amount", "count")
).reset_index().sort_values(["pickup_hour", "pickup_borough"])
print(speed_by_hour.head(10).to_string())
del sample_df

# Save partial metrics before export
metrics_pre = {
    "engine": "ray",
    "phase_durations": {
        "ingestion_sec": round(ingestion_sec, 2),
        "cleaning_sec": round(cleaning_sec, 2),
        "joining_sec": round(joining_sec, 2),
        "transformation_sec": round(transformation_sec, 2),
    },
    "output_row_count": output_row_count,
    "snapshots": snapshots
}
with open(f"{RESULTS_DIR}/ray_metrics_partial.json", "w") as f:
    json.dump(metrics_pre, f, indent=2)
print("Partial metrics saved.")

# ─────────────────────────────────────────
# STEP 4: EXPORT — 5% sample, local write
# ─────────────────────────────────────────
print("\n=== STEP 4: EXPORT ===")
t_export_start = time.time()

output_path = f"{RESULTS_DIR}/ray_output"
os.makedirs(output_path, exist_ok=True)

print("Sampling 5% for parquet export...")
export_df = transformed_ds.random_sample(fraction=0.05).to_pandas()
print(f"Sampled {len(export_df):,} rows")
export_df.to_parquet(f"{output_path}/part-00000.parquet", index=False)
del export_df
print("Export done.")

t_export_end = time.time()
writing_sec = t_export_end - t_export_start
print(f"Exported to: {output_path}")
print(f"Export time: {writing_sec:.2f}s")
snapshots.append(get_resource_snapshot("after_export"))

# ─────────────────────────────────────────
# BENCHMARK SUMMARY
# ─────────────────────────────────────────
elapsed_sec = ingestion_sec + cleaning_sec + joining_sec + transformation_sec + writing_sec

print("\n" + "="*50)
print("RAY BENCHMARK SUMMARY")
print("="*50)
print(f"Ingestion time:       {ingestion_sec:.2f}s")
print(f"Cleansing time:       {cleaning_sec:.2f}s")
print(f"Join time:            {joining_sec:.2f}s")
print(f"UDF time:             {transformation_sec:.2f}s  ← Python-native advantage")
print(f"Export time:          {writing_sec:.2f}s")
print(f"TOTAL WALL CLOCK:     {elapsed_sec:.2f}s")
print("="*50)

metrics = {
    "engine": "ray",
    "phase_durations": {
        "ingestion_sec": round(ingestion_sec, 2),
        "cleaning_sec": round(cleaning_sec, 2),
        "joining_sec": round(joining_sec, 2),
        "transformation_sec": round(transformation_sec, 2),
        "writing_sec": round(writing_sec, 2),
        "elapsed_sec": round(elapsed_sec, 2),
    },
    "output_row_count": output_row_count,
    "snapshots": snapshots
}

with open(f"{RESULTS_DIR}/ray_metrics.json", "w") as f:
    json.dump(metrics, f, indent=2)

print(f"Metrics saved: {RESULTS_DIR}/ray_metrics.json")
print(f"Ray dashboard: http://{HEAD_IP}:8265")

ray.shutdown()