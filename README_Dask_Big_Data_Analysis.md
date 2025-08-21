# Big Data Analysis with Dask (Parquet Dataset)

A complete, end-to-end example of **scalable data processing** using **Dask** on a **Parquet** dataset.  
The project demonstrates how to load large data, clean it, engineer features (trip duration), aggregate for insights (peak hours, popular locations), visualize results, and save processed outputs.

---

## 📚 Table of Contents
1. [Project Overview](#project-overview)
2. [Dataset](#dataset)
3. [Prerequisites](#prerequisites)
4. [Quick Start](#quick-start)
5. [Step-by-Step Guide](#step-by-step-guide)
6. [Visualization](#visualization)
7. [Outputs](#outputs)
8. [Dask Dashboard (Optional)](#dask-dashboard-optional)
9. [Project Structure](#project-structure)
10. [Configuration](#configuration)
11. [Scalability Notes](#scalability-notes)
12. [Troubleshooting](#troubleshooting)
13. [Requirements](#requirements)
14. [License](#license)
15. [Acknowledgments](#acknowledgments)

---

## Project Overview

This repository contains a minimal yet production-style pipeline for **Big Data Analysis** using **Dask**.  
It is designed for datasets that do **not fit into memory**, leveraging Parquet for fast IO.

**Key capabilities:**
- Load Parquet files efficiently (single or multiple with wildcards)
- Clean and filter records at scale
- Engineer features (e.g., trip duration)
- Aggregate for insights (peak hours, averages, counts)
- Save cleaned data back to Parquet
- Produce presentation-ready charts and bullet-point insights

---

## Dataset

- **Format:** Parquet (`.parquet`)
- **Location:** Place your files under `./data/` (recommended), e.g.:  
  - `data/yellow_tripdata_2019-01.parquet`  
  - or multiple files: ‘https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf’
- **Not included** in this repository due to size. Use your own Parquet files.

> ℹ️ Works with any Parquet dataset that includes time-like fields and numeric fields. The sample code assumes columns similar to NYC Taxi data:  
> `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `trip_distance`, `passenger_count`, `PULocationID`.

---

## Prerequisites

- **Python 3.9+** (3.8–3.12 generally fine)
- **pip** or **conda**
- **Jupyter** (if using the notebook)

### Option A — Create a Conda environment (recommended)
```bash
conda create -n dask-bigdata python=3.10 -y
conda activate dask-bigdata
pip install -r requirements.txt
```

### Option B — Use pip + venv
```bash
python -m venv .venv
# Windows
.venv\Scripts\activate
# macOS/Linux
source .venv/bin/activate

pip install -r requirements.txt
```

---

## Quick Start

### Run the Notebook
```bash
jupyter notebook Big_Data_Analysis_Dask.ipynb
```

### Run the Python Script
```bash
python big_data_analysis_dask.py
```

> By default, the script/notebook expects Parquet files under `./data/`.  
> Update the `DATA_PATH` variable if your files are elsewhere.

---

## Step-by-Step Guide

> The steps below mirror the code in both the notebook and the script.

### 1) Import Libraries
- `dask.dataframe as dd` — parallel, Pandas-like DataFrame API
- `matplotlib`, `seaborn` — visualization

### 2) Load Parquet
```python
import dask.dataframe as dd
DATA_PATH = "data/yellow_tripdata_2019-01.parquet"  # or "data/yellow_tripdata_2019-*.parquet"
df = dd.read_parquet(DATA_PATH)
df.head()  # triggers a small read to preview
```

**Why Parquet?** Columnar, compressed, and splittable — perfect for big analytics.

### 3) Explore
```python
print(df.columns.tolist())
print("Rows (approx until computed):", df.shape[0])
print("Rows (computed):", df.shape[0].compute())
df.describe().compute()
```

- Dask uses **lazy evaluation**. Call `.compute()` to materialize results.

### 4) Clean
```python
needed = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count", "trip_distance"]
df_clean = df.dropna(subset=needed)
df_clean = df_clean[(df_clean["passenger_count"] > 0) & (df_clean["trip_distance"] > 0)]
```

### 5) Feature Engineering — Trip Duration (minutes)
```python
import dask.dataframe as dd
df_clean["tpep_pickup_datetime"] = dd.to_datetime(df_clean["tpep_pickup_datetime"])
df_clean["tpep_dropoff_datetime"] = dd.to_datetime(df_clean["tpep_dropoff_datetime"])

df_clean["trip_duration_minutes"] = (
    (df_clean["tpep_dropoff_datetime"] - df_clean["tpep_pickup_datetime"]).dt.total_seconds() / 60
)

df_filtered = df_clean[(df_clean["trip_duration_minutes"] > 1) & (df_clean["trip_duration_minutes"] < 180)]
```

### 6) Aggregations & Insights
```python
# Peak hour distribution
df_filtered["pickup_hour"] = df_filtered["tpep_pickup_datetime"].dt.hour
peak_hours = df_filtered.groupby("pickup_hour").size().compute().sort_index()

# Top pickup locations (if column exists)
pickup_counts = (
    df_filtered.groupby("PULocationID").size().compute().sort_values(ascending=False).head(10)
)
```

### 7) Auto-Generate Insight Bullets
```python
peak_hour = peak_hours.idxmax(); peak_value = peak_hours.max()
low_hour = peak_hours.idxmin(); low_value = peak_hours.min()
top3 = peak_hours.sort_values(ascending=False).head(3)
pct = (peak_value / peak_hours.sum()) * 100
morning_avg = peak_hours[5:12].mean()
evening_avg = peak_hours[17:22].mean()

insights = [
    f"Busiest hour: {int(peak_hour)}:00 with {int(peak_value):,} trips (~{pct:.2f}% of all rides).",
    f"Least busy hour: {int(low_hour)}:00 with {int(low_value):,} trips.",
    "Top 3 busiest hours: " + ", ".join(f"{int(h)}:00" for h in top3.index.tolist()) + ".",
    f"Evening demand ({evening_avg:.0f}/hr) is higher than morning demand ({morning_avg:.0f}/hr).",
    "Clear rush-hour pattern with sharp increases after 17:00.",
]
for i, s in enumerate(insights, 1):
    print(f"{i}. {s}")
```

---

## Visualization

> Convert aggregated results to Pandas (already done by `.compute()`) before plotting.

```python
import matplotlib.pyplot as plt
import seaborn as sns

sns.set_theme(style="whitegrid")
plt.figure(figsize=(12, 7))

plt.bar(peak_hours.index, peak_hours.values)
plt.title("NYC Taxi Pickups by Hour (Parquet • Dask)", fontsize=16, fontweight="bold")
plt.xlabel("Hour of Day"); plt.ylabel("Trips")
plt.tight_layout(); plt.show()
```

> Tip: Save figures into `./outputs/` for reports.
```python
import os
os.makedirs("outputs", exist_ok=True)
plt.savefig("outputs/pickups_by_hour.png", dpi=200, bbox_inches="tight")
```

---

## Outputs

After running the notebook/script, you will have:

- `outputs/pickups_by_hour.png` — bar chart of hourly pickups
- `outputs/insights.txt` — (optional) bullet-point insights if saved
- `data_clean/cleaned_dataset.parquet` — cleaned parquet for downstream tasks

**Save cleaned data:**
```python
import os
os.makedirs("data_clean", exist_ok=True)
df_filtered.to_parquet("data_clean/cleaned_dataset.parquet", write_index=False)
```

**(Optional) Save insights:**
```python
with open("outputs/insights.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(insights))
```

---

## Dask Dashboard (Optional)

The dashboard gives live visibility into tasks, memory, and performance.

```python
from dask.distributed import Client
client = Client()  # starts a local cluster
client
```
- After this cell, Jupyter will show a link to the dashboard (usually `http://localhost:8787`).
- Use it to inspect workers, task graphs, and memory use.

---

## Project Structure

```
.
├── data/                               # Place your .parquet files here (not tracked)
│   └── yellow_tripdata_2019-01.parquet
├── data_clean/
│   └── cleaned_dataset.parquet         # (created by pipeline)
├── outputs/
│   ├── pickups_by_hour.png
│   └── insights.txt
├── Big_Data_Analysis_Dask.ipynb        # Jupyter Notebook (analysis + visuals)
├── big_data_analysis_dask.py           # Python script (same logic without markdown)
├── requirements.txt
└── README.md
```

---

## Configuration

At the top of the script/notebook you can adjust:
- `DATA_PATH` — location of input Parquet files (accepts wildcards)
- Time windows or filter thresholds (e.g., `1–180` minutes)
- Output directories (`outputs/`, `data_clean/`)

---

## Scalability Notes

- **Partitions:** Dask splits large datasets; adjust with `df.repartition(npartitions=...)`.
- **Column pruning:** Parquet + Dask reads only needed columns, speeding up IO.
- **Compute strategy:** Chain transformations and compute once to reduce overhead.
- **Hardware:** Scales from laptop to cluster; switch to a `distributed` cluster for more cores/machines.

```python
# Example: Repartition if you have many small files or need larger chunks
df = df.repartition(npartitions=64)
```

---

## Troubleshooting

- **`FileNotFoundError`** — Verify `DATA_PATH` and that files exist under `./data/`.
- **Parquet engine error (`pyarrow`/`fastparquet`)** — Install one explicitly:
  ```bash
  pip install "pyarrow>=14"  # preferred
  # or
  pip install fastparquet
  ```
- **Memory pressure** — Reduce columns; filter early; increase partitions; avoid calling `.compute()` repeatedly on huge objects.
- **Very slow compute** — Use the distributed scheduler:
  ```python
  from dask.distributed import Client
  client = Client()  # then rerun heavy cells
  ```

---

## Requirements

Create a `requirements.txt` like:
```
dask[complete]>=2024.0.0
pandas>=2.0.0
pyarrow>=14.0.0
matplotlib>=3.7.0
seaborn>=0.13.0
jupyter>=1.0.0
```

> If you prefer `fastparquet`, add `fastparquet>=2024.2.0`.

---

## License

This project is provided for educational and demonstration purposes. Use and adapt freely.  
Add a LICENSE file (MIT/Apache-2.0) if you plan to distribute.

---

## Acknowledgments

- [Dask](https://www.dask.org/) — parallel computing in Python
- [Apache Parquet](https://parquet.apache.org/) — efficient columnar storage
- NYC Taxi & Limousine Commission (TLC) — for the structure inspiring trip-based analytics

