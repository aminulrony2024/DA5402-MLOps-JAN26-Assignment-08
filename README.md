# DA5402 Assignment 08 — Ray vs Spark: NYC Taxi Pipeline Benchmark


## Project Structure

```
ASSIGNMENT_08/
├── data/                          # NYC Yellow Taxi parquet files + zone 
│   ├── yellow_tripdata_2022-01.parquet
│   ├── ... (24 months)
│   └── taxi_zone_lookup.csv
├── results/
│   ├── compare_metrics.py         # generates comparison plots
│   ├── ray_metrics.json           # Ray benchmark output
│   ├── spark_metrics.json         # Spark benchmark output
│   └── ray_vs_spark_comparison.png
├── Screenshots/
│   ├── Ray Dashboard.png
│   ├── Ray dashboard with timing.png
│   ├── Spark Dashboard.png
│   ├── Spark Export complete.png
│   └── Spark job timeline.png
├── ray_clean.py                   # Ray pipeline script
├── spark_clean.py                 # Spark pipeline script
├── requirements.txt
├── README.md
└── Report A8.pdf
```

---


### Install dependencies (both machines)

**Aminul (master):**
```bash
source ~/ray-venv/bin/activate
pip install pyspark==4.1.1 ray[data]==2.54.0 pandas pyarrow psutil numpy matplotlib seaborn
```

**worker:**
```bash
micromamba activate main3
# packages already installed
```

---

## Data Setup (Aminul only)

```bash
mkdir -p ~/Assignment_08/data ~/Assignment_08/results
cd ~/Assignment_08/data

for month in 01 02 03 04 05 06 07 08 09 10 11 12; do
  wget -q "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2022-${month}.parquet"
done
wget "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
```

### NFS Share (Aminul → Worker)

**Aminul (Master):**
```bash
sudo apt install nfs-kernel-server -y
echo "/home/aminulrony2024/Desktop/Assignment_08/data     10.42.186.88(ro,sync,no_subtree_check,no_root_squash)" | sudo tee -a /etc/exports
echo "/home/aminulrony2024/Desktop/Assignment_08/results  10.42.186.88(rw,sync,no_subtree_check,no_root_squash)" | sudo tee -a /etc/exports
sudo exportfs -a && sudo systemctl restart nfs-kernel-server
```

**Worker:**
```bash
sudo apt install nfs-common -y
sudo mkdir -p /home/aminulrony2024/Desktop/Assignment_08/{data,results}
sudo mount 10.42.185.111:/home/aminulrony2024/Desktop/Assignment_08/data    /home/aminulrony2024/Desktop/Assignment_08/data
sudo mount 10.42.185.111:/home/aminulrony2024/Desktop/Assignment_08/results /home/aminulrony2024/Desktop/Assignment_08/results
```

---

## Spark Cluster Setup


```bash
# Aminul:
source ~/ray-venv/bin/activate
$SPARK_HOME/sbin/start-master.sh

# Worker:
micromamba activate main3
$SPARK_HOME/sbin/start-worker.sh spark://10.42.185.111:7077
```

Verify at: **http://10.42.185.111:8080** — should show 1 worker ALIVE.

### Run Spark pipeline

```bash
# Aminul:
source ~/ray-venv/bin/activate
cd ~/Assignment_08
python spark_clean.py
```

Results saved to `results/spark_metrics.json`.

---

## Ray Cluster Setup

### Start (Aminul starts head, worker joins)

```bash
# Aminul (head):
source ~/ray-venv/bin/activate
ray start --head --port=6379 \
  --dashboard-host=0.0.0.0 --dashboard-port=8265 \
  --object-store-memory=1500000000

# worker:
micromamba activate main3
ray start --address=10.42.185.111:6379 --num-cpus=4
```

Verify at: **http://10.42.185.111:8265** — should show 2 nodes.

### Run Ray pipeline

```bash
# Aminul:
source ~/ray-venv/bin/activate
cd ~/Assignment_08
python ray_clean.py
```

Results saved to `results/ray_metrics.json`.

---

## Generate Comparison Plot

```bash
source ~/ray-venv/bin/activate
cd ~/Assignment_08/results
python compare_metrics.py
# output: ray_vs_spark_comparison.png
```

---

## Benchmark Results Summary

| Phase        | Ray (s)  | Spark (s) | Winner       |
|-------------|---------|----------|--------------|
| Ingest       | 4.99    | 59.68    | Ray  12×    |
| Clean        | 304.42  | 174.92   | Spark 1.7×  |
| Join         | 193.90  | 177.92   | Spark 1.1×  |
| Transform    | 161.89  | 318.32   | Ray  2×     |
| Write        | 65.60   | 149.30   | Ray  2.3×   |
| **TOTAL**    | **730.80** | **880.14** | **Ray 1.2×** |

| Resource      | Ray    | Spark  |
|--------------|--------|--------|
| Peak CPU (%) | 15.3   | 33.3   |
| Peak RAM (GB)| 10.64  | 7.45   |
| Output rows  | 72,420,920 | 72,420,920 |

**Verdict:** Ray wins overall (17% faster). Spark wins on memory efficiency and the cleaning phase.

---

## Service URLs

| Service           | URL                           |
|------------------|-------------------------------|
| Spark Master UI   | http://10.42.185.111:8080     |
| Spark App UI      | http://10.42.185.111:4040     |
| Ray Dashboard     | http://10.42.185.111:8265     |

---

## Common Issues

| Problem | Fix |
|---------|-----|
| `Cannot assign requested address` | Wrong `SPARK_MASTER_HOST` — use `hostname -I \| awk '{print $1}'` |
| `serialVersionUID mismatch` | PySpark version mismatch — both must use same version |
| Python version mismatch in Ray | Both machines must be exactly 3.11.15 |
| NFS `access denied` | IP changed — update `/etc/exports`, run `sudo exportfs -a` |
| `OutOfDiskError` in Ray | Use external drive for `--temp-dir` |
| Space in path breaks scripts | `ln -s "/path with space" ~/nospace` |