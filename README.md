# Chicago Food Inspections: Spark Lakehouse Pipeline

PySpark + Delta Lake pipeline on the course Hadoop/Spark cluster:

```
CSV (raw, HDFS) -> Parquet (partitioned by year) -> Bronze Delta -> Silver Delta -> Gold Delta
```

The full write-up with evidence is in **[REPORT.md](REPORT.md)**.

## Repository layout

| Path | What it is |
|---|---|
| `jobs/common.py` | Spark session (Delta enabled), HDFS paths, explicit CSV schema, timing/plan helpers |
| `jobs/transforms.py` | Bronze -> Silver cleaning, data-quality rules, dedup, violation parsing (shared by jobs 02 and 05) |
| `jobs/01_csv_to_parquet.py` | Task 2: explicit-schema load, partitioned Parquet, 3 CSV vs Parquet queries, codecs |
| `jobs/02_lakehouse.py` | Task 3.1-3.4: Bronze, Silver (+ quarantine, DQ results, constraints), Gold tables |
| `jobs/03_delta_operations.py` | Task 3.5: APPEND, MERGE, schema evolution, constraints, history, time travel, RESTORE |
| `jobs/04_analysis.py` | Task 4: KPIs, outcome analysis, violation patterns |
| `jobs/05_incremental.py` | Task 5.1-5.2: 4 date batches, initial load + idempotent MERGE, control table |
| `jobs/06_optimization.py` | Task 5.3-5.4: partition pruning, caching, broadcast join, shuffle partitions + plans |
| `make_charts.py` | Charts for the report from `results/*.csv|json` |
| `run.ps1` | Runs the jobs on the cluster and copies evidence back to `results/` |
| `cluster/` | The cluster configuration used (copies of the course compose / Dockerfile files) |
| `results/` | Evidence produced by the runs: text outputs, plans, timings, CSVs, charts, logs |

The dataset and all generated Parquet/Delta data live in HDFS and are **not** in the repository.

## Prerequisites

* Docker Desktop, and the course cluster (`docker-hadoop` folder: Hadoop 3.2.1, 3 datanodes,
  Spark 3.5.7 master + 1 worker with 1 core / 1 GiB).
* Internet access from the `spark-master` container the first time: `spark-submit --packages`
  downloads `io.delta:delta-spark_2.12:3.2.1` (Delta Lake for Spark 3.5) into `/opt/work/.ivy2`.
* For charts only: Python 3 with `matplotlib` and `pandas` on the host.

## Run instructions

```powershell
# 1. start the cluster (from the docker-hadoop folder)
docker compose -f docker-compose.yml -f docker-compose.spark.yml up -d
docker compose exec namenode hdfs dfsadmin -safemode get      # must be OFF

# 2. download the dataset (outside the repo) and load it into HDFS
curl.exe -L -o D:\data\food_inspections.csv "https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD"
.\run.ps1 -LoadData -Csv D:\data\food_inspections.csv -Jobs @()

# 3. run every job (or a subset: .\run.ps1 -Jobs 02,03)
.\run.ps1

# 4. charts
python -m venv .venv; .venv\Scripts\pip install matplotlib pandas
.venv\Scripts\python make_charts.py
```

`run.ps1` assumes the cluster folder is `..\lab 1\docker-hadoop`; pass `-HadoopDir` otherwise.
Jobs must run in order the first time (01 creates the Parquet data, 02 the Delta tables used by 03-06).

## HDFS layout

```
/food/raw/food_inspections.csv
/food/parquet/inspections/inspection_year=YYYY/   snappy, partitioned
/food/parquet/inspections_flat/                   snappy, not partitioned (baseline)
/food/parquet/codec/{uncompressed,snappy,gzip,zstd}/
/food/delta/bronze_inspections      /food/delta/silver_inspections
/food/delta/silver_violations       /food/delta/quarantine_inspections
/food/delta/dq_results              /food/delta/gold/<table>
/food/delta/demo_ops                /food/delta/incremental_silver (+ incremental_control)
```
