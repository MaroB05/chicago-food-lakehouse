"""Task 2: CSV -> Parquet, query comparison, compression comparison."""
from pyspark.sql import functions as F

from common import (PARQUET, PARQUET_CODEC, PARQUET_FLAT, RAW_CSV, Report,
                    hdfs_delete, hdfs_file_count, hdfs_size, read_raw_csv,
                    spark_session, time_action, timed)

spark = spark_session("01-csv-to-parquet")
rep = Report("01_csv_to_parquet")


def with_dates(df):
    """Derived columns used by the queries and for partitioning."""
    return (df.withColumn("inspection_dt", F.to_date("inspection_date", "MM/dd/yyyy"))
              .withColumn("inspection_year", F.year("inspection_dt")))


# ---------------------------------------------------------------- 1. load CSV
rep.h("1. Load CSV with an explicit schema")
csv_df = read_raw_csv(spark)
rep.add(csv_df._jdf.schema().treeString())
with timed(rep, "csv full count"):
    n_rows = csv_df.count()
rep.add(f"CSV rows: {n_rows:,}")
rep.data["csv_rows"] = n_rows
rep.data["csv_partitions"] = csv_df.rdd.getNumPartitions()
rep.df("Sample rows", csv_df.select("inspection_id", "dba_name", "facility_type",
                                    "risk", "inspection_date", "results"), 5)

date_range = with_dates(csv_df).agg(F.min("inspection_dt").alias("min_date"),
                                    F.max("inspection_dt").alias("max_date")).first()
rep.add(f"Inspection date range: {date_range.min_date} .. {date_range.max_date}")
rep.data["date_range"] = [str(date_range.min_date), str(date_range.max_date)]

# --------------------------------------------- 2. Parquet partitioned by year
rep.h("2. Convert to Parquet partitioned by inspection_year (snappy)")
typed = with_dates(csv_df)
hdfs_delete(spark, PARQUET)
with timed(rep, "write parquet partitioned by year (snappy)"):
    # repartition by year -> one file per year partition (no small-file explosion)
    (typed.repartition("inspection_year")
          .write.mode("overwrite")
          .option("compression", "snappy")
          .partitionBy("inspection_year")
          .parquet(PARQUET))
hdfs_delete(spark, PARQUET_FLAT)
with timed(rep, "write parquet flat (snappy)"):
    typed.coalesce(4).write.mode("overwrite").option("compression", "snappy").parquet(PARQUET_FLAT)

sizes = {
    "csv": hdfs_size(spark, RAW_CSV),
    "parquet_partitioned_snappy": hdfs_size(spark, PARQUET),
    "parquet_flat_snappy": hdfs_size(spark, PARQUET_FLAT),
}
rep.data["storage_bytes"] = sizes
rep.data["parquet_partitioned_files"] = hdfs_file_count(spark, PARQUET)
for k, v in sizes.items():
    rep.add(f"{k:30s} {v/1024/1024:10.1f} MiB  ({v/sizes['csv']*100:5.1f}% of CSV)")

pq_df = spark.read.parquet(PARQUET)
rep.add(pq_df._jdf.schema().treeString())
rep.df("Rows per year partition", pq_df.groupBy("inspection_year").count().orderBy("inspection_year"), 40)

# ------------------------------------------ 3/4. three equivalent queries
rep.h("3/4. Equivalent queries on CSV and Parquet (1 warm-up + median of 3 runs, fresh DataFrame each run)")


def q1(df):  # outcome counts per year
    return (df.groupBy("inspection_year", "results").count()
              .orderBy("inspection_year", "results"))


def q2(df):  # fail rate by facility type for high-risk establishments
    return (df.filter(F.col("risk") == "Risk 1 (High)")
              .groupBy("facility_type")
              .agg(F.count("*").alias("inspections"),
                   F.round(F.avg((F.col("results") == "Fail").cast("int")) * 100, 2)
                   .alias("fail_pct"))
              .filter("inspections >= 500")
              .orderBy(F.desc("fail_pct")).limit(10))


def q3(df):  # 2024 failures by zip (selective filter on the partition column)
    return (df.filter((F.col("inspection_year") == 2024) & (F.col("results") == "Fail"))
              .groupBy("zip").count().orderBy(F.desc("count")).limit(10))


queries = {"Q1 outcomes per year": q1,
           "Q2 high-risk fail rate by facility type": q2,
           "Q3 2024 failures by zip": q3}
sources = {"csv": lambda: with_dates(read_raw_csv(spark)),
           "parquet": lambda: spark.read.parquet(PARQUET)}

timings = {}
for qname, q in queries.items():
    timings[qname] = {}
    for sname, src in sources.items():
        df = q(src())
        med, runs, rows = time_action(lambda: q(src()).collect(), runs=3, warmup=1)
        timings[qname][sname] = {"median_s": round(med, 3),
                                 "runs_s": [round(r, 3) for r in runs]}
        rep.add(f"[{qname}] {sname:8s} median {med:6.2f}s runs {['%.2f' % r for r in runs]}")
        if sname == "parquet":
            rep.df(f"{qname} result", df, 12)
        rep.plan(f"{qname} on {sname}", df)
rep.data["query_timings"] = timings

# ------------------------------------------------ 5. compression options
rep.h("5. Parquet compression codecs (same data, flat layout, 4 files)")
codec_results = {}
for codec in ["uncompressed", "snappy", "gzip", "zstd"]:
    path = f"{PARQUET_CODEC}/{codec}"
    hdfs_delete(spark, path)
    try:
        src = spark.read.parquet(PARQUET_FLAT)
        med_w, _, _ = time_action(
            lambda: src.coalesce(4).write.mode("overwrite")
                       .option("compression", codec).parquet(path), runs=1)
        size = hdfs_size(spark, path)
        def scan():
            return (spark.read.parquet(path).groupBy("results")
                    .agg(F.count("*"), F.countDistinct("license_no"),
                         F.max(F.length("violations"))))   # forces reading the big column
        med_r, runs, _ = time_action(lambda: scan().collect(), runs=3, warmup=1)
        codec_results[codec] = {"bytes": size, "write_s": round(med_w, 3),
                                "scan_median_s": round(med_r, 3)}
        rep.add(f"{codec:13s} size {size/1024/1024:8.1f} MiB  write {med_w:6.2f}s  "
                f"scan(median) {med_r:5.2f}s")
    except Exception as e:  # noqa: BLE001 - report unsupported codecs
        codec_results[codec] = {"error": str(e)[:300]}
        rep.add(f"{codec:13s} FAILED: {str(e)[:300]}")
rep.data["codecs"] = codec_results

rep.write()
spark.stop()
