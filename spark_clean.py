"""
DA5402 A8 — Spark Pipeline: NYC Taxi Data Cleaning & Benchmarking
spark_clean.py
"""

import time
import psutil
import os
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

# ─────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────
DATA_DIR    = "/home/aminulrony2024/Desktop/Assignment_08/data"
RESULTS_DIR = "/home/aminulrony2024/Desktop/Assignment_08/results"
MASTER_IP   = "10.42.185.111"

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
# SPARK SESSION
# ─────────────────────────────────────────
spark = SparkSession.builder \
    .appName("A8_Spark_NYC_Taxi_Clean") \
    .master(f"spark://{MASTER_IP}:7077") \
    .config("spark.executor.memory", "4g") \
    .config("spark.driver.memory", "2g") \
    .config("spark.executor.cores", "4") \
    .config("spark.sql.shuffle.partitions", "8") \
    .config("spark.sql.parquet.enableVectorizedReader", "false") \
    .config("spark.sql.parquet.compression.codec", "uncompressed") \
    .config("spark.io.compression.codec", "lz4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print(f"Spark version: {spark.version}")
print(f"Spark UI: http://{MASTER_IP}:4040")

snapshots = []

# ─────────────────────────────────────────
# STEP 1: INGESTION
# ─────────────────────────────────────────
print("\n=== STEP 1: INGESTION ===")
t_ingest_start = time.time()
snapshots.append(get_resource_snapshot("before_ingest"))

import glob
parquet_files = sorted(glob.glob(f"{DATA_DIR}/yellow_tripdata_*.parquet"))
print(f"Found {len(parquet_files)} files")
from pyspark.sql.types import DoubleType, LongType, StringType, TimestampNTZType

from functools import reduce

COMMON_COLS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
    "PULocationID", "DOLocationID", "payment_type", "fare_amount",
    "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge", "airport_fee"
]

def normalize(df):
    for c in df.columns:
        if c != c.lower():
            df = df.withColumnRenamed(c, c.lower())
    for col in ["passenger_count", "RatecodeID", "VendorID", "PULocationID", "DOLocationID", "payment_type"]:
        col_l = col.lower()
        if col_l in [c.lower() for c in df.columns]:
            df = df.withColumn(col_l, F.col(col_l).cast(DoubleType()))
    if "airport_fee" not in [c.lower() for c in df.columns]:
        df = df.withColumn("airport_fee", F.lit(0.0).cast(DoubleType()))
    return df.select([c.lower() for c in COMMON_COLS if c.lower() in [x.lower() for x in df.columns]] +
                     [c for c in ["airport_fee"] if c not in [x.lower() for x in df.columns]])

dfs = []
for pf in parquet_files:
    df = normalize(spark.read.parquet(pf))
    dfs.append(df)

trip_df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)
print(f"Loaded trip records: {trip_df.count():,}")
print(f"Columns: {trip_df.columns}")

zone_df = spark.read.option("header", "true").csv(f"{DATA_DIR}/taxi_zone_lookup.csv")
zone_df = zone_df.withColumn("LocationID", F.col("LocationID").cast("integer"))
print(f"Loaded zone records: {zone_df.count():,}")

t_ingest_end = time.time()
ingestion_sec = t_ingest_end - t_ingest_start
print(f"Ingestion time: {ingestion_sec:.2f}s")
snapshots.append(get_resource_snapshot("after_ingest"))

# ─────────────────────────────────────────
# STEP 2: CLEANSING
# ─────────────────────────────────────────
print("\n=== STEP 2: CLEANSING ===")
t_clean_start = time.time()

raw_row_count = trip_df.count()

cleaned = trip_df.dropna(subset=[
    "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "trip_distance", "fare_amount",
    "PULocationID", "DOLocationID"
])
cleaned = cleaned.dropDuplicates()
cleaned = cleaned.filter(
    (F.col("trip_distance") > 0) &
    (F.col("fare_amount") > 0) &
    (F.col("passenger_count") > 0) &
    (F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))
)
cleaned = cleaned \
    .withColumn("pickup_dt",  F.to_timestamp("tpep_pickup_datetime")) \
    .withColumn("dropoff_dt", F.to_timestamp("tpep_dropoff_datetime")) \
    .withColumn("pickup_hour", F.hour("pickup_dt")) \
    .withColumn("pickup_date", F.to_date("pickup_dt"))

output_row_count = cleaned.count()
t_clean_end = time.time()
cleaning_sec = t_clean_end - t_clean_start

print(f"Raw records:     {raw_row_count:,}")
print(f"Cleaned records: {output_row_count:,}")
print(f"Dropped:         {raw_row_count - output_row_count:,}")
print(f"Cleansing time:  {cleaning_sec:.2f}s")
snapshots.append(get_resource_snapshot("after_clean"))

# ─────────────────────────────────────────
# STEP 3A: HEAVY JOIN
# ─────────────────────────────────────────
print("\n=== STEP 3A: HEAVY JOIN ===")
t_join_start = time.time()

joined = cleaned.join(
    zone_df.select(
        F.col("LocationID").alias("PULocationID"),
        F.col("Zone").alias("pickup_zone"),
        F.col("Borough").alias("pickup_borough")
    ),
    on="PULocationID", how="left"
)
joined = joined.join(
    zone_df.select(
        F.col("LocationID").alias("DOLocationID"),
        F.col("Zone").alias("dropoff_zone"),
        F.col("Borough").alias("dropoff_borough")
    ),
    on="DOLocationID", how="left"
)

join_count = joined.count()
t_join_end = time.time()
joining_sec = t_join_end - t_join_start

print(f"Records after join: {join_count:,}")
print(f"Join time: {joining_sec:.2f}s")
snapshots.append(get_resource_snapshot("after_join"))

# ─────────────────────────────────────────
# STEP 3B: UDF — AVERAGE SPEED PER HOUR
# ─────────────────────────────────────────
print("\n=== STEP 3B: PYTHON UDF — AVG SPEED ===")
t_udf_start = time.time()

@F.udf(returnType=DoubleType())
def compute_speed_mph(distance, pickup, dropoff):
    """Compute average speed in mph."""
    try:
        duration_hrs = (dropoff.timestamp() - pickup.timestamp()) / 3600.0
        if duration_hrs <= 0:
            return 0.0
        speed = distance / duration_hrs
        return float(min(speed, 120.0))
    except Exception:
        return 0.0

transformed = joined.withColumn(
    "avg_speed_mph",
    compute_speed_mph(
        F.col("trip_distance"),
        F.col("pickup_dt"),
        F.col("dropoff_dt")
    )
)
transformed = transformed \
    .withColumn("trip_duration_mins",
        (F.unix_timestamp("dropoff_dt") - F.unix_timestamp("pickup_dt")) / 60.0) \
    .withColumn("cost_per_mile",
        F.when(F.col("trip_distance") > 0,
               F.col("fare_amount") / F.col("trip_distance")).otherwise(0.0))

speed_by_hour = transformed.groupBy("pickup_hour", "pickup_borough") \
    .agg(
        F.avg("avg_speed_mph").alias("mean_speed_mph"),
        F.avg("trip_duration_mins").alias("mean_duration_mins"),
        F.avg("fare_amount").alias("mean_fare"),
        F.count("*").alias("trip_count")
    ).orderBy("pickup_hour", "pickup_borough")

speed_by_hour.show(10, truncate=False)

t_udf_end = time.time()
transformation_sec = t_udf_end - t_udf_start
print(f"UDF + aggregation time: {transformation_sec:.2f}s")
snapshots.append(get_resource_snapshot("after_udf"))

# ─────────────────────────────────────────
# STEP 4: EXPORT
# ─────────────────────────────────────────
# Save partial metrics before export
metrics_pre = {
    "engine": "spark",
    "phase_durations": {
        "ingestion_sec": round(ingestion_sec, 2),
        "cleaning_sec": round(cleaning_sec, 2),
        "joining_sec": round(joining_sec, 2),
        "transformation_sec": round(transformation_sec, 2),
    },
    "raw_row_count": raw_row_count,
    "output_row_count": output_row_count,
    "snapshots": snapshots
}
with open(f"{RESULTS_DIR}/spark_metrics_partial.json", "w") as f:
    json.dump(metrics_pre, f, indent=2)
print("Partial metrics saved.")

print("\n=== STEP 4: EXPORT ===")
t_export_start = time.time()

output_path = f"{RESULTS_DIR}/spark_output"
os.makedirs(output_path, exist_ok=True)

print("Sampling 5% for export...")
import pandas as pd
pdf = transformed.sample(fraction=0.05, seed=42).toPandas()
print(f"Collected {len(pdf):,} rows, writing parquet...")
pdf.to_parquet(f"{output_path}/part-00000.parquet", index=False)
del pdf
print("Written.")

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
print("SPARK BENCHMARK SUMMARY")
print("="*50)
print(f"Ingestion time:       {ingestion_sec:.2f}s")
print(f"Cleansing time:       {cleaning_sec:.2f}s")
print(f"Join time:            {joining_sec:.2f}s")
print(f"UDF time:             {transformation_sec:.2f}s  ← JVM overhead")
print(f"Export time:          {writing_sec:.2f}s")
print(f"TOTAL WALL CLOCK:     {elapsed_sec:.2f}s")
print("="*50)

metrics = {
    "engine": "spark",
    "phase_durations": {
        "ingestion_sec": round(ingestion_sec, 2),
        "cleaning_sec": round(cleaning_sec, 2),
        "joining_sec": round(joining_sec, 2),
        "transformation_sec": round(transformation_sec, 2),
        "writing_sec": round(writing_sec, 2),
        "elapsed_sec": round(elapsed_sec, 2),
    },
    "raw_row_count": raw_row_count,
    "output_row_count": output_row_count,
    "snapshots": snapshots
}

with open(f"{RESULTS_DIR}/spark_metrics.json", "w") as f:
    json.dump(metrics, f, indent=2)

print(f"Metrics saved: {RESULTS_DIR}/spark_metrics.json")
print(f"Spark UI screenshots: http://{MASTER_IP}:4040")

spark.stop()