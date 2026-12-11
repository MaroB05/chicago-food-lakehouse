"""Shared helpers for the Chicago Food Inspections lakehouse jobs.

Every job runs on the course cluster (driver in the spark-master container,
executors on spark-worker-1) and stores data in HDFS. Text evidence (timings,
plans, query outputs) is written to RESULTS_DIR on the driver, which run.ps1
copies back to the repository's results/ folder.
"""
import json
import os
import statistics
import time
from contextlib import contextmanager

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

HDFS = "hdfs://namenode:9000"
BASE = f"{HDFS}/food"
RAW_CSV = f"{BASE}/raw/food_inspections.csv"

PARQUET = f"{BASE}/parquet/inspections"            # snappy, partitioned by year
PARQUET_FLAT = f"{BASE}/parquet/inspections_flat"  # snappy, not partitioned
PARQUET_CODEC = f"{BASE}/parquet/codec"            # /<codec> variants

BRONZE = f"{BASE}/delta/bronze_inspections"
SILVER = f"{BASE}/delta/silver_inspections"
SILVER_VIOL = f"{BASE}/delta/silver_violations"
QUARANTINE = f"{BASE}/delta/quarantine_inspections"
DQ_RESULTS = f"{BASE}/delta/dq_results"
GOLD = f"{BASE}/delta/gold"                        # /<table>
INCR = f"{BASE}/delta/incremental_silver"
DEMO = f"{BASE}/delta/demo_ops"

RESULTS_DIR = os.environ.get("RESULTS_DIR", "/opt/work/results")

# Explicit schema matching the CSV header exported by the Chicago data portal.
# Dates are read as strings and parsed explicitly (format MM/dd/yyyy) so that a
# malformed date becomes a data-quality finding instead of a silent null.
RAW_SCHEMA = StructType([
    StructField("inspection_id", IntegerType(), True),
    StructField("dba_name", StringType(), True),
    StructField("aka_name", StringType(), True),
    StructField("license_no", IntegerType(), True),
    StructField("facility_type", StringType(), True),
    StructField("risk", StringType(), True),
    StructField("address", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("zip", StringType(), True),
    StructField("inspection_date", StringType(), True),
    StructField("inspection_type", StringType(), True),
    StructField("results", StringType(), True),
    StructField("violations", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("location", StringType(), True),
])


def spark_session(app_name, extra=None):
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # 1 worker core / 1 GiB: keep shuffles small.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
    )
    for k, v in (extra or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(RESULTS_DIR, exist_ok=True)
    return spark


def read_raw_csv(spark):
    return (spark.read
            .option("header", "true")
            .option("multiLine", "true")   # violations contain embedded newlines
            .option("quote", '"')
            .option("escape", '"')
            .option("mode", "PERMISSIVE")
            .schema(RAW_SCHEMA)
            .csv(RAW_CSV))


def hdfs_size(spark, path):
    """Total bytes stored under an HDFS path (one replica)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return 0
    return fs.getContentSummary(p).getLength()


def hdfs_file_count(spark, path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs.getContentSummary(p).getFileCount()


def hdfs_delete(spark, path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(p):
        fs.delete(p, True)


def time_action(fn, runs=3, warmup=0):
    """Run fn `runs` times (after `warmup` untimed runs); return
    (median_seconds, all_seconds, last_result).

    fn must build a NEW DataFrame on every call: re-collecting the same
    DataFrame lets adaptive query execution reuse its already materialised
    shuffle stages, which makes repeated runs look ~50x faster than they are."""
    for _ in range(warmup):
        fn()
    times, result = [], None
    for _ in range(runs):
        t0 = time.perf_counter()
        result = fn()
        times.append(time.perf_counter() - t0)
    return statistics.median(times), times, result


def plan_text(df, mode="formatted"):
    """Return the text of df.explain(mode) instead of printing it."""
    return df._sc._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), mode)


def show_text(df, n=30, truncate=60):
    return df._jdf.showString(n, truncate, False)


class Report:
    """Collects text evidence for one job and writes it to RESULTS_DIR."""

    def __init__(self, name):
        self.name = name
        self.lines = []
        self.data = {}

    def h(self, title):
        self.add(f"\n{'=' * 78}\n{title}\n{'=' * 78}")

    def add(self, text):
        print(text, flush=True)
        self.lines.append(str(text))

    def df(self, title, df, n=30, truncate=60):
        self.add(f"\n--- {title} ---")
        self.add(show_text(df, n, truncate))

    def plan(self, title, df):
        text = plan_text(df)
        self.add(f"\n--- PLAN: {title} ---\n{text}")
        return text

    def save_df_csv(self, name, df):
        """Small result sets only: collected on the driver."""
        rows = df.collect()
        cols = df.columns
        path = os.path.join(RESULTS_DIR, f"{name}.csv")
        import csv
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(cols)
            for r in rows:
                w.writerow([r[c] for c in cols])

    def write(self):
        with open(os.path.join(RESULTS_DIR, f"{self.name}.txt"), "w",
                  encoding="utf-8") as f:
            f.write("\n".join(self.lines) + "\n")
        if self.data:
            with open(os.path.join(RESULTS_DIR, f"{self.name}.json"), "w",
                      encoding="utf-8") as f:
                json.dump(self.data, f, indent=2, default=str)


@contextmanager
def timed(report, label):
    t0 = time.perf_counter()
    yield
    secs = time.perf_counter() - t0
    report.add(f"[time] {label}: {secs:.2f} s")
    report.data.setdefault("timings", {})[label] = round(secs, 3)
