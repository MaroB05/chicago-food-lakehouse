"""Task 3.5: APPEND, MERGE, Time Travel, schema evolution, history and
constraints, demonstrated on a Delta table built from Silver records."""
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import DEMO, SILVER, Report, hdfs_delete, spark_session

spark = spark_session("03-delta-operations")
rep = Report("03_delta_operations")
hdfs_delete(spark, DEMO)

COLS = ["inspection_id", "license_no", "dba_name", "facility_type", "risk_level",
        "zip", "inspection_dt", "inspection_year", "inspection_type_group",
        "results", "violation_count"]
silver = spark.read.format("delta").load(SILVER).select(*COLS)
h1 = silver.filter("inspection_dt BETWEEN '2025-01-01' AND '2025-06-30'")
h2 = silver.filter("inspection_dt BETWEEN '2025-07-01' AND '2025-12-31'")


def err(e):
    """The informative line of a Spark/Delta error (not the Py4J wrapper)."""
    lines = [l.strip() for l in str(e).splitlines() if l.strip()]
    for l in lines:
        if "violate" in l.lower() or "constraint" in l.lower():
            return l[:400]
    return lines[0][:400]


def count():
    return spark.read.format("delta").load(DEMO).count()


# v0 CREATE --------------------------------------------------------------
rep.h("v0  CREATE: first half of 2025")
h1.write.format("delta").partitionBy("inspection_year").save(DEMO)
rep.add(f"rows after v0: {count():,}")
time.sleep(2)
ts_after_v0 = spark.sql(f"DESCRIBE HISTORY delta.`{DEMO}`").agg(F.max("timestamp")).first()[0]

# v1 APPEND --------------------------------------------------------------
rep.h("v1  APPEND: second half of 2025")
h2.write.format("delta").mode("append").save(DEMO)
rep.add(f"rows after v1 (append): {count():,}")

# v2 MERGE ---------------------------------------------------------------
rep.h("v2  MERGE: corrections for existing ids + brand-new inspections (upsert)")
existing = spark.read.format("delta").load(DEMO)
corrections = (existing.filter("results = 'Pass w/ Conditions'").limit(25)
               .withColumn("results", F.lit("Pass"))       # corrected outcome
               .withColumn("violation_count", F.lit(0)))
# materialise so later reads do not re-evaluate against a newer table version
corrections = spark.createDataFrame(corrections.collect(), corrections.schema)
new_rows = (silver.filter("inspection_dt >= '2026-01-01'").limit(40))
updates = corrections.unionByName(new_rows)
rep.add(f"source rows: {updates.count()} (25 corrections, 40 new)")
dt = DeltaTable.forPath(spark, DEMO)
(dt.alias("t").merge(updates.alias("s"), "t.inspection_id = s.inspection_id")
   .whenMatchedUpdateAll()
   .whenNotMatchedInsertAll()
   .execute())
rep.add(f"rows after v2 (merge): {count():,}")
m = (spark.sql(f"DESCRIBE HISTORY delta.`{DEMO}`").filter("operation = 'MERGE'")
     .select("version", "operationMetrics").first())
om = m.operationMetrics
rep.add("MERGE metrics: " + ", ".join(f"{k}={om[k]}" for k in
        ["numSourceRows", "numTargetRowsUpdated", "numTargetRowsInserted",
         "numTargetRowsDeleted"] if k in om))

# v3 Schema evolution ----------------------------------------------------
rep.h("v3  SCHEMA EVOLUTION: append rows carrying a new column")
with_new_col = (silver.filter("inspection_dt >= '2026-02-01'").limit(10)
                .withColumn("inspector_note", F.lit("follow-up scheduled")))
try:
    with_new_col.write.format("delta").mode("append").save(DEMO)
except Exception as e:  # noqa: BLE001
    rep.add("Without mergeSchema the write is REJECTED (schema enforcement):\n  "
            + str(e).splitlines()[0][:300])
with_new_col.write.format("delta").mode("append").option("mergeSchema", "true").save(DEMO)
demo = spark.read.format("delta").load(DEMO)
rep.add(f"rows after v3: {demo.count():,}")
rep.add(demo._jdf.schema().treeString())
rep.df("new column: old rows read as NULL, new rows have the value",
       demo.groupBy("inspector_note").count(), 5)

# v4/v5 Constraint ------------------------------------------------------
rep.h("v4  CONSTRAINT: CHECK (violation_count >= 0 AND results IS NOT NULL)")
spark.sql(f"ALTER TABLE delta.`{DEMO}` ADD CONSTRAINT valid_row "
          "CHECK (violation_count >= 0 AND results IS NOT NULL)")
bad = (silver.filter("inspection_dt >= '2026-03-01'").limit(3)
       .withColumn("violation_count", F.lit(-1)).withColumn("inspector_note", F.lit(None).cast("string")))
try:
    bad.write.format("delta").mode("append").save(DEMO)
    rep.add("UNEXPECTED: invalid rows were accepted")
except Exception as e:  # noqa: BLE001
    rep.add("Invalid append REJECTED by constraint:\n  " + err(e))
rep.add(f"rows after rejected write (unchanged): {count():,}")

# Same check on the real Silver table (constraints added by job 02)
silver_full = spark.read.format("delta").load(SILVER)
bad_silver = silver_full.limit(1).withColumn("results", F.lit("Maybe"))
try:
    bad_silver.write.format("delta").mode("append").save(SILVER)
    rep.add("UNEXPECTED: Silver accepted an invalid result")
except Exception as e:  # noqa: BLE001
    rep.add("Silver rejected results='Maybe':\n  " + err(e))

# v5 DELETE (to show another operation in history) ------------------------
spark.sql(f"DELETE FROM delta.`{DEMO}` WHERE results = 'Out of Business'")
rep.add(f"rows after DELETE of 'Out of Business': {count():,}")

# History ---------------------------------------------------------------
rep.h("TABLE HISTORY")
hist = spark.sql(f"DESCRIBE HISTORY delta.`{DEMO}`")
rep.df("history", hist.select("version", "timestamp", "operation",
                              "operationParameters", "operationMetrics"), 20, 110)
rep.save_df_csv("delta_demo_history", hist.select("version", "timestamp", "operation",
                                                  "operationParameters", "operationMetrics"))

# Time travel -------------------------------------------------------------
rep.h("TIME TRAVEL")
for v in range(0, 6):
    try:
        c = spark.read.format("delta").option("versionAsOf", v).load(DEMO).count()
        rep.add(f"versionAsOf {v}: {c:,} rows")
    except Exception as e:  # noqa: BLE001
        rep.add(f"versionAsOf {v}: n/a ({str(e)[:80]})")
c_ts = spark.read.format("delta").option("timestampAsOf", str(ts_after_v0)).load(DEMO).count()
rep.add(f"timestampAsOf '{ts_after_v0}' (just after v0): {c_ts:,} rows")
sample_id = corrections.select("inspection_id").first()[0]
rep.df(f"inspection_id {sample_id} at v1 (before MERGE)",
       spark.read.format("delta").option("versionAsOf", 1).load(DEMO)
            .filter(F.col("inspection_id") == sample_id).select("inspection_id", "results", "violation_count"))
rep.df(f"inspection_id {sample_id} now (after MERGE)",
       spark.read.format("delta").load(DEMO)
            .filter(F.col("inspection_id") == sample_id).select("inspection_id", "results", "violation_count"))
rep.df("SQL time travel: SELECT ... VERSION AS OF 0",
       spark.sql(f"SELECT inspection_type_group, COUNT(*) AS n FROM delta.`{DEMO}` VERSION AS OF 0 "
                 "GROUP BY inspection_type_group ORDER BY n DESC"), 10)

rep.h("RESTORE to version 1 (undo merge, schema change and delete)")
spark.sql(f"RESTORE TABLE delta.`{DEMO}` TO VERSION AS OF 1")
rep.add(f"rows after RESTORE: {count():,}  (equals v1)")
rep.df("history (latest 3)", spark.sql(f"DESCRIBE HISTORY delta.`{DEMO}`")
       .select("version", "operation", "operationParameters").limit(3), 3, 100)

rep.write()
spark.stop()
