"""Task 5.3-5.4: optimisation techniques, before/after timings and
explain("formatted") plans.

  A. Partition pruning   (flat Parquet vs year-partitioned Parquet / Delta)
  B. Caching             (repeated queries on an uncached vs cached DataFrame)
  C. Broadcast join      (sort-merge join vs broadcast hash join)
  D. Shuffle partitions  (200 default partitions vs 8 for a 1-core cluster)
"""
from pyspark.sql import functions as F

from common import (PARQUET, PARQUET_FLAT, SILVER, SILVER_VIOL, Report,
                    spark_session, time_action)

spark = spark_session("06-optimization")
rep = Report("06_optimization")
results = {}


def bench(label, make_df, runs=3):
    df = make_df()
    med, runs_s, _ = time_action(lambda: make_df().collect(), runs=runs, warmup=1)
    rep.add(f"[time] {label}: median {med:.2f}s  runs {['%.2f' % r for r in runs_s]}")
    return med, df


# ------------------------------------------------------- A. partition pruning
rep.h("A. Partition pruning: 2024 inspections by result, incl. longest violation text")


def q_year(path, fmt="parquet"):
    def make():
        df = spark.read.format(fmt).load(path)
        return (df.filter(F.col("inspection_year") == 2024).groupBy("results")
                  .agg(F.count("*").alias("n"), F.max(F.length("violations")).alias("max_len")))
    return make


spark.conf.set("spark.sql.parquet.filterPushdown", "false")
t_flat_nopush, df_flat_nopush = bench("flat parquet, row-group filter pushdown OFF", q_year(PARQUET_FLAT))
rep.plan("flat parquet, pushdown off (note: no PushedFilters)", df_flat_nopush)
spark.conf.set("spark.sql.parquet.filterPushdown", "true")
t_flat, df_flat = bench("flat parquet (no partitions), pushdown ON", q_year(PARQUET_FLAT))
t_part, df_part = bench("year-partitioned parquet", q_year(PARQUET))
t_delta, df_delta = bench("year-partitioned delta silver", q_year(SILVER, "delta"))
rep.plan("flat parquet", df_flat)
rep.plan("partitioned parquet", df_part)
rep.plan("partitioned delta", df_delta)


def files_read(df):
    """Number of files the scan actually read (from the executed plan metrics)."""
    df.collect()
    plan = df._jdf.queryExecution().executedPlan()
    found = []

    def walk(node):
        name = node.nodeName()
        if "Scan" in name:
            metrics = node.metrics()
            it = metrics.keySet().iterator()
            while it.hasNext():
                k = it.next()
                if k in ("numFiles", "numPartitions", "filesSize"):
                    found.append(f"{k}={metrics.apply(k).value()}")
        children = node.children()
        for i in range(children.size()):
            walk(children.apply(i))
        # AQE wraps the plan; query stages are leaves that hold their plan
        if name == "AdaptiveSparkPlan":
            walk(node.executedPlan())
        elif "QueryStage" in name:
            walk(node.plan())
    walk(plan)
    return ", ".join(found)


rep.add(f"flat parquet scan metrics:        {files_read(df_flat)}")
rep.add(f"partitioned parquet scan metrics: {files_read(df_part)}")
results["partition_pruning"] = {"flat_nopushdown_s": t_flat_nopush, "flat_s": t_flat, "partitioned_parquet_s": t_part,
                                "partitioned_delta_s": t_delta}

# ----------------------------------------------------------------- B. caching
rep.h("B. Caching: four queries over the same filtered Silver subset")
base = (spark.read.format("delta").load(SILVER)
        .filter("results IN ('Pass','Pass w/ Conditions','Fail')")
        .select("inspection_year", "risk_level", "facility_type", "zip",
                "inspection_type_group", "results", "violation_count"))
queries = [
    lambda d: d.groupBy("risk_level").agg(F.avg("violation_count")),
    lambda d: d.groupBy("facility_type").count().orderBy(F.desc("count")).limit(10),
    lambda d: d.groupBy("zip").agg(F.avg((F.col("results") == "Fail").cast("int"))),
    lambda d: d.groupBy("inspection_year", "inspection_type_group").count(),
]


def run_all(d):
    for q in queries:
        q(d).collect()


t_nocache, runs_nc, _ = time_action(lambda: run_all(base), runs=3, warmup=1)
rep.add(f"[time] 4 queries, no cache: median {t_nocache:.2f}s  runs {['%.2f' % r for r in runs_nc]}")
cached = base.cache()
t_fill, _, _ = time_action(lambda: cached.count(), runs=1)
rep.add(f"[time] materialise cache (one-off): {t_fill:.2f}s")
t_cache, runs_c, _ = time_action(lambda: run_all(cached), runs=3)
rep.add(f"[time] 4 queries, cached:   median {t_cache:.2f}s  runs {['%.2f' % r for r in runs_c]}")
rep.plan("query 1 without cache", queries[0](base))
rep.plan("query 1 with cache (InMemoryTableScan)", queries[0](cached))
storage = spark.sparkContext._jsc.sc().getRDDStorageInfo()
for s in storage:
    rep.add(f"cached RDD: {s.name()[:60]}  memSize={s.memSize()/1024/1024:.1f} MiB  "
            f"diskSize={s.diskSize()/1024/1024:.1f} MiB  partitions={s.numCachedPartitions()}")
cached.unpersist(blocking=True)
results["caching"] = {"no_cache_s": t_nocache, "cache_fill_s": t_fill, "cached_s": t_cache}

# ---------------------------------------------------------- C. broadcast join
rep.h("C. Broadcast join: violations (large) x violation dimension (small)")
viol = spark.read.format("delta").load(SILVER_VIOL).filter("violation_number IS NOT NULL")
dim = (viol.groupBy("code_version", "violation_number")
           .agg(F.first("violation_title").alias("title"))
           .withColumn("category",
                       F.when(F.col("title").rlike("HAND|HYGIENE|EMPLOYEE|HEALTH"), "Personnel")
                        .when(F.col("title").rlike("TEMPERATURE|COOL|HOT|COLD|THERM"), "Temperature")
                        .when(F.col("title").rlike("PEST|RODENT|INSECT|VERMIN"), "Pests")
                        .when(F.col("title").rlike("CLEAN|SANIT|WASH"), "Cleanliness")
                        .when(F.col("title").rlike("CERTIF|PERMIT|POSTED|LICENSE"), "Administrative")
                        .otherwise("Other")))
dim = spark.createDataFrame(dim.collect(), dim.schema)   # a genuine small table
rep.add(f"fact rows: {viol.count():,}   dimension rows: {dim.count()}")


def join_query(hint):
    d = F.broadcast(dim) if hint else dim
    return (viol.join(d, ["code_version", "violation_number"])
                .groupBy("category").agg(F.count("*").alias("citations"),
                                         F.avg((F.col("results") == "Fail").cast("int")).alias("fail_share")))


spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
t_smj, df_smj = bench("sort-merge join (broadcast disabled)", lambda: join_query(False))
rep.plan("sort-merge join", df_smj)
t_bhj, df_bhj = bench("broadcast hash join (hint)", lambda: join_query(True))
rep.plan("broadcast hash join", df_bhj)
rep.df("join result", df_bhj.orderBy(F.desc("citations")), 10)
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
spark.conf.unset("spark.sql.adaptive.autoBroadcastJoinThreshold")
results["broadcast_join"] = {"sort_merge_s": t_smj, "broadcast_s": t_bhj}

# ------------------------------------------------- D. shuffle partitions
rep.h("D. Shuffle partitions: 200 (Spark default) vs 8, AQE coalescing off")
spark.conf.set("spark.sql.adaptive.enabled", "false")


def agg_q():
    return viol.groupBy("violation_number", "inspection_year").agg(F.count("*"))


spark.conf.set("spark.sql.shuffle.partitions", "200")
t_200, df_200 = bench("groupBy with 200 shuffle partitions", agg_q)
rep.add(f"output partitions: {df_200.rdd.getNumPartitions()}")
spark.conf.set("spark.sql.shuffle.partitions", "8")
t_8, df_8 = bench("groupBy with 8 shuffle partitions", agg_q)
rep.add(f"output partitions: {df_8.rdd.getNumPartitions()}")
rep.plan("200 partitions", df_200)
rep.plan("8 partitions", df_8)
spark.conf.set("spark.sql.adaptive.enabled", "true")
results["shuffle_partitions"] = {"p200_s": t_200, "p8_s": t_8}

rep.data["results"] = {k: {kk: round(vv, 3) for kk, vv in v.items()} for k, v in results.items()}
rep.write()
spark.stop()
