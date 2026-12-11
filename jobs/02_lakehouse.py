"""Task 3.1-3.4: Parquet -> Bronze -> Silver -> Gold Delta tables with data
quality checks, quarantine and table constraints."""
import uuid

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import (BRONZE, DQ_RESULTS, GOLD, PARQUET, QUARANTINE, SILVER,
                    SILVER_VIOL, Report, hdfs_delete, hdfs_size, spark_session,
                    timed)
from transforms import (VALID_RESULTS, apply_quality, bronze_to_silver,
                        explode_violations, quality_rules, standardize)

spark = spark_session("02-lakehouse")
rep = Report("02_lakehouse")
run_id = str(uuid.uuid4())[:8]

for p in [BRONZE, SILVER, SILVER_VIOL, QUARANTINE, DQ_RESULTS, GOLD]:
    hdfs_delete(spark, p)

# ------------------------------------------------------------------ BRONZE
rep.h("BRONZE: raw records from Parquet + ingestion metadata (append-only)")
with timed(rep, "bronze write"):
    bronze_src = (spark.read.parquet(PARQUET)
                  .withColumn("_ingested_at", F.current_timestamp())
                  .withColumn("_source_file", F.input_file_name())
                  .withColumn("_batch_id", F.lit("full-load")))
    (bronze_src.write.format("delta").mode("overwrite")
               .partitionBy("inspection_year").save(BRONZE))
rep.add(f"Bronze rows from the city's file: {spark.read.format('delta').load(BRONZE).count():,}")

# The published file is already clean (no duplicate ids, no invalid dates or
# results). To exercise the Silver rules we APPEND a clearly labelled synthetic
# "faulty feed" batch that mimics typical upstream problems. Every one of these
# records carries _batch_id = 'synthetic-faulty-feed'.
rep.h("BRONZE: APPEND synthetic faulty feed (to exercise data-quality rules)")
base = spark.read.format("delta").load(BRONZE).filter("_batch_id = 'full-load'")
meta = {"_ingested_at": F.current_timestamp(), "_batch_id": F.lit("synthetic-faulty-feed"),
        "_source_file": F.lit("synthetic")}


def faulty(df, **cols):
    for k, v in {**cols, **meta}.items():
        df = df.withColumn(k, v)
    return df


sample = base.filter("inspection_year = 2025").orderBy("inspection_id")
feed = (
    faulty(sample.limit(300))                                            # exact re-sent rows
    .unionByName(faulty(sample.filter("violations IS NOT NULL").limit(100),   # re-published, edited
                        violations=F.concat("violations", F.lit(
                            " | 55. PHYSICAL FACILITIES INSTALLED, MAINTAINED & CLEAN - "
                            "Comments: ADDED IN CORRECTION"))))
    .unionByName(faulty(sample.limit(20), inspection_id=F.lit(None).cast("int")))
    .unionByName(faulty(sample.limit(20), inspection_date=F.lit("13/45/2025"),
                        inspection_dt=F.lit(None).cast("date")))
    .unionByName(faulty(sample.limit(20), inspection_date=F.lit("01/01/2031"),
                        inspection_dt=F.lit("2031-01-01").cast("date")))
    .unionByName(faulty(sample.limit(20), results=F.lit("PASSED??")))
    .unionByName(faulty(sample.limit(20), dba_name=F.lit("   ")))
    .unionByName(faulty(sample.limit(30), facility_type=F.lit("  RESTAURANT "),
                        city=F.lit("chicagochicago"), zip=F.lit("6060")))
)
feed.write.format("delta").mode("append").save(BRONZE)
bronze = spark.read.format("delta").load(BRONZE)
n_bronze = bronze.count()
rep.df("Bronze rows per batch", bronze.groupBy("_batch_id").count(), 5)
rep.df("Bronze history", spark.sql(f"DESCRIBE HISTORY delta.`{BRONZE}`")
       .select("version", "operation", "operationMetrics"), 5, 100)
rep.add(f"Bronze rows: {n_bronze:,}")
rep.add(bronze._jdf.schema().treeString())

# ------------------------------------------------------------------ SILVER
rep.h("SILVER: cleaned, typed, deduplicated, violations parsed")
from pyspark import StorageLevel
std = apply_quality(standardize(bronze)).persist(StorageLevel.DISK_ONLY)

# Data quality profile on every Bronze record (before dedup / quarantine)
rules = quality_rules()
agg_exprs = [F.sum(F.when(cond, 1).otherwise(0)).alias(name) for name, (cond, _) in rules.items()]
counts = std.agg(*agg_exprs).first().asDict()
dup_ids = (std.groupBy("inspection_id").count().filter("count > 1")
              .agg(F.count("*").alias("ids"), F.sum(F.col("count") - 1).alias("extra")).first())
exact_dups = n_bronze - bronze.drop("_ingested_at", "_source_file", "_batch_id").distinct().count()

dq_rows = [(run_id, name, "critical" if crit else "warning", int(counts[name]), n_bronze)
           for name, (_, crit) in rules.items()]
dq_rows.append((run_id, "duplicate_inspection_id_rows", "dedup", int(dup_ids.extra or 0), n_bronze))
dq_rows.append((run_id, "exact_duplicate_rows", "dedup", int(exact_dups), n_bronze))
dq = (spark.createDataFrame(dq_rows, "run_id string, rule string, severity string, "
                                     "failed_records long, total_records long")
      .withColumn("failed_pct", F.round(F.col("failed_records") / F.col("total_records") * 100, 3))
      .withColumn("checked_at", F.current_timestamp()))
dq.write.format("delta").mode("append").save(DQ_RESULTS)
rep.df("Data quality results", dq.drop("run_id", "checked_at"), 30, 0)
rep.save_df_csv("dq_results", dq.drop("run_id"))

std.unpersist(blocking=True)
# the dedup window sorts whole rows (incl. long violation text): use smaller
# shuffle partitions so each task fits in the 1 GiB executor
spark.conf.set("spark.sql.shuffle.partitions", "32")
silver, quarantine = bronze_to_silver(bronze)
with timed(rep, "silver write"):
    (silver.write.format("delta").mode("overwrite")
           .partitionBy("inspection_year").save(SILVER))
with timed(rep, "quarantine write"):
    (quarantine.withColumn("_quarantined_at", F.current_timestamp())
               .withColumn("_run_id", F.lit(run_id))
               .write.format("delta").mode("overwrite").save(QUARANTINE))
spark.conf.set("spark.sql.shuffle.partitions", "8")

silver = spark.read.format("delta").load(SILVER)
q = spark.read.format("delta").load(QUARANTINE)
n_silver, n_q = silver.count(), q.count()
rep.add(f"Silver rows: {n_silver:,}   Quarantined: {n_q:,}   "
        f"Removed as duplicates: {n_bronze - n_q - n_silver:,}")
rep.data.update(bronze_rows=n_bronze, silver_rows=n_silver, quarantine_rows=n_q,
                duplicates_removed=n_bronze - n_q - n_silver)
rep.add(silver._jdf.schema().treeString())
rep.df("Quarantine reasons",
       q.select(F.explode("dq_errors").alias("reason")).groupBy("reason").count(), 20)
rep.df("Quarantine sample",
       q.select("inspection_id", "dba_name", "inspection_date", "results", "dq_errors"), 10)
rep.add("Re-published rows kept in Silver with the correction: "
        f"{silver.filter(F.col('violations').contains('ADDED IN CORRECTION')).count()} of 100")
rep.add("Faulty-feed rows normalised (city 'chicagochicago' -> CHICAGO, '  RESTAURANT ' -> Restaurant):")
rep.df("normalised sample", silver.join(
    bronze.filter("_batch_id = 'synthetic-faulty-feed' AND city = 'chicagochicago'")
          .select("inspection_id").distinct(), "inspection_id")
    .select("inspection_id", "facility_type", "city", "zip", "dq_warnings"), 3, 0)
rep.df("Silver: violations parsed (sample)",
       silver.filter("violation_count > 0").select(
           "inspection_id", "results", "violation_count", "violation_numbers",
           F.col("violation_items")[0]["title"].alias("first_violation_title")), 5, 50)
rep.df("Silver: normalised risk", silver.groupBy("risk", "risk_level").count().orderBy("risk"), 10)
rep.df("Silver: inspection type groups",
       silver.groupBy("inspection_type_group").count().orderBy(F.desc("count")), 10)

# Constraints: NOT NULL + CHECK. Future writes violating them are rejected.
rep.h("SILVER constraints")
spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT id_not_null CHECK (inspection_id IS NOT NULL)")
spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT date_not_null CHECK (inspection_dt IS NOT NULL)")
valid_list = ", ".join(f"'{r}'" for r in VALID_RESULTS)
spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT valid_result CHECK (results IN ({valid_list}))")
spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT non_negative_violations CHECK (violation_count >= 0)")
props = spark.sql(f"SHOW TBLPROPERTIES delta.`{SILVER}`").filter(F.col("key").startswith("delta.constraints"))
rep.df("Silver CHECK constraints", props, 10, 0)

with timed(rep, "silver_violations write"):
    (explode_violations(silver).write.format("delta").mode("overwrite")
        .partitionBy("inspection_year").save(SILVER_VIOL))
sv = spark.read.format("delta").load(SILVER_VIOL)
rep.add(f"Silver violation rows: {sv.count():,}")

# ------------------------------------------------------------------ GOLD
rep.h("GOLD: analytical tables")
silver.createOrReplaceTempView("silver")
sv.createOrReplaceTempView("silver_violations")
OUTCOME = "results IN ('Pass', 'Pass w/ Conditions', 'Fail')"

gold_sql = {
    # one row of headline KPIs
    "kpi_summary": f"""
        SELECT COUNT(*)                                                      AS inspections,
               COUNT(DISTINCT license_no)                                    AS establishments,
               ROUND(AVG(CASE WHEN results IN ('Pass','Pass w/ Conditions') THEN 1 ELSE 0 END)*100, 2) AS pass_rate_pct,
               ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2)                       AS fail_rate_pct,
               ROUND(AVG(CASE WHEN results = 'Pass w/ Conditions' THEN 1 ELSE 0 END)*100, 2)         AS conditional_pass_pct,
               ROUND(AVG(violation_count), 2)                                AS avg_violations_per_inspection,
               ROUND(AVG(CASE WHEN results = 'Fail' THEN violation_count END), 2) AS avg_violations_failed,
               ROUND(AVG(CASE WHEN inspection_type_group = 'Re-inspection'
                              THEN CASE WHEN results <> 'Fail' THEN 1 ELSE 0 END END)*100, 2) AS reinspection_pass_rate_pct,
               ROUND(AVG(CASE WHEN inspection_type_group = 'Complaint'
                              THEN CASE WHEN results = 'Fail' THEN 1 ELSE 0 END END)*100, 2) AS complaint_fail_rate_pct,
               ROUND(AVG(CASE WHEN inspection_type_group = 'Canvass'
                              THEN CASE WHEN results = 'Fail' THEN 1 ELSE 0 END END)*100, 2) AS canvass_fail_rate_pct
        FROM silver WHERE {OUTCOME}""",
    "outcomes_by_month": f"""
        SELECT inspection_year, inspection_month,
               COUNT(*) AS inspections,
               SUM(CASE WHEN results = 'Pass' THEN 1 ELSE 0 END)               AS pass,
               SUM(CASE WHEN results = 'Pass w/ Conditions' THEN 1 ELSE 0 END) AS pass_w_conditions,
               SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)               AS fail,
               ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2) AS fail_rate_pct
        FROM silver WHERE {OUTCOME}
        GROUP BY inspection_year, inspection_month""",
    "outcomes_by_risk": f"""
        SELECT risk_level, COUNT(*) AS inspections,
               ROUND(AVG(CASE WHEN results = 'Pass' THEN 1 ELSE 0 END)*100, 2) AS pass_pct,
               ROUND(AVG(CASE WHEN results = 'Pass w/ Conditions' THEN 1 ELSE 0 END)*100, 2) AS cond_pct,
               ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2) AS fail_pct,
               ROUND(AVG(violation_count), 2) AS avg_violations
        FROM silver WHERE {OUTCOME} GROUP BY risk_level""",
    "outcomes_by_facility_type": f"""
        SELECT facility_type, COUNT(*) AS inspections,
               ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2) AS fail_pct,
               ROUND(AVG(violation_count), 2) AS avg_violations
        FROM silver WHERE {OUTCOME} GROUP BY facility_type HAVING COUNT(*) >= 1000""",
    "outcomes_by_zip": f"""
        SELECT zip, COUNT(*) AS inspections,
               ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2) AS fail_pct,
               ROUND(AVG(latitude), 5) AS lat, ROUND(AVG(longitude), 5) AS lon
        FROM silver WHERE {OUTCOME} AND zip IS NOT NULL GROUP BY zip HAVING COUNT(*) >= 500""",
    "outcomes_by_inspection_type": f"""
        SELECT inspection_type_group, COUNT(*) AS inspections,
               ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2) AS fail_pct
        FROM silver WHERE {OUTCOME} GROUP BY inspection_type_group""",
    "top_violations": f"""
        SELECT code_version, violation_number, FIRST(violation_title) AS violation_title,
               COUNT(*) AS occurrences,
               COUNT(DISTINCT inspection_id) AS inspections_cited,
               ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2) AS pct_in_failed_inspections
        FROM silver_violations WHERE {OUTCOME} AND violation_number IS NOT NULL
        GROUP BY code_version, violation_number""",
    "repeat_failures": """
        SELECT license_no, FIRST(dba_name) AS dba_name, FIRST(facility_type) AS facility_type,
               COUNT(*) AS inspections, SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) AS fails
        FROM silver WHERE license_no > 0 GROUP BY license_no""",
}
for name, sql in gold_sql.items():
    path = f"{GOLD}/{name}"
    spark.sql(sql).write.format("delta").mode("overwrite").save(path)
    spark.read.format("delta").load(path).createOrReplaceTempView(f"gold_{name}")
    rep.add(f"gold_{name}: {spark.table(f'gold_{name}').count():,} rows, "
            f"{hdfs_size(spark, path)/1024:.1f} KiB")

rep.df("gold_kpi_summary", spark.table("gold_kpi_summary"), 5, 0)

rep.h("Layer sizes in HDFS (one replica)")
for name, path in [("bronze", BRONZE), ("silver", SILVER), ("silver_violations", SILVER_VIOL),
                   ("quarantine", QUARANTINE), ("gold (all)", GOLD)]:
    rep.add(f"{name:20s} {hdfs_size(spark, path)/1024/1024:8.1f} MiB")

rep.write()
spark.stop()
