"""Task 5.1-5.2: date-based batches, initial load + incremental MERGE,
idempotent re-runs (no duplicates), batch control table."""
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import BASE, INCR, PARQUET, Report, hdfs_delete, spark_session
from transforms import bronze_to_silver

CONTROL = f"{BASE}/delta/incremental_control"

# Batches cover the whole dataset (date ranges are inclusive).
BATCHES = [
    ("b1", "2010-01-01", "2017-12-31"),   # initial load
    ("b2", "2018-01-01", "2021-12-31"),
    ("b3", "2022-01-01", "2024-12-31"),
    ("b4", "2025-01-01", "2099-12-31"),
]

spark = spark_session("05-incremental", {"spark.sql.shuffle.partitions": "32"})
rep = Report("05_incremental")
reset = "--keep" not in sys.argv
if reset:
    hdfs_delete(spark, INCR)
    hdfs_delete(spark, CONTROL)


def source_batch(start, end):
    """The batch's records as they arrive from the Parquet landing zone."""
    return (spark.read.parquet(PARQUET)
            .filter(F.col("inspection_dt").between(start, end))
            .withColumn("_ingested_at", F.current_timestamp()))


def process(batch_id, start, end):
    silver, quarantine = bronze_to_silver(source_batch(start, end))
    silver = (silver
              # content hash: lets the merge skip rows that did not change
              .withColumn("_row_hash", F.sha2(F.concat_ws("||", "inspection_id", "results",
                                                          "violations", "inspection_dt",
                                                          "risk", "facility_type", "dba_name"), 256))
              .withColumn("_batch_id", F.lit(batch_id))
              .withColumn("_processed_at", F.current_timestamp()))
    if not DeltaTable.isDeltaTable(spark, INCR):
        mode = "initial load"
        silver.write.format("delta").partitionBy("inspection_year").save(INCR)
        metrics = {"numTargetRowsInserted": silver.count(), "numTargetRowsUpdated": 0}
    else:
        mode = "incremental merge"
        tgt = DeltaTable.forPath(spark, INCR)
        v_before = spark.sql(f"DESCRIBE HISTORY delta.`{INCR}` LIMIT 1").first()["version"]
        # 1) change detection: keep only rows that are new or whose content
        #    hash differs from the stored one (re-sent rows drop out here)
        current = spark.read.format("delta").load(INCR).select("inspection_id", "_row_hash")
        changes = silver.join(current, ["inspection_id", "_row_hash"], "left_anti")
        # 2) idempotent upsert keyed on (inspection_year, inspection_id);
        #    the year predicate lets Delta prune target partitions
        (tgt.alias("t")
            .merge(changes.alias("s"),
                   "t.inspection_year = s.inspection_year AND t.inspection_id = s.inspection_id")
            .whenMatchedUpdateAll(condition="t._row_hash <> s._row_hash")
            .whenNotMatchedInsertAll()
            .execute())
        last = spark.sql(f"DESCRIBE HISTORY delta.`{INCR}` LIMIT 1").first()
        if last["version"] == v_before:
            # nothing new or changed: Delta did not even create a commit
            mode = "re-run: no changes, no commit"
            metrics = {"numSourceRows": 0, "numTargetRowsInserted": 0, "numTargetRowsUpdated": 0}
        else:
            metrics = {k: int(last["operationMetrics"].get(k, 0) or 0) for k in
                       ["numSourceRows", "numTargetRowsInserted", "numTargetRowsUpdated"]}
    total = spark.read.format("delta").load(INCR).count()
    distinct = spark.read.format("delta").load(INCR).select("inspection_id").distinct().count()
    version = spark.sql(f"DESCRIBE HISTORY delta.`{INCR}` LIMIT 1").first()["version"]
    ctrl = spark.createDataFrame(
        [(batch_id, start, end, mode, int(metrics.get("numTargetRowsInserted", 0)),
          int(metrics.get("numTargetRowsUpdated", 0)), quarantine.count(), total, int(version))],
        "batch_id string, start_date string, end_date string, mode string, inserted long, "
        "updated long, quarantined long, table_rows long, table_version int"
    ).withColumn("processed_at", F.current_timestamp())
    ctrl.write.format("delta").mode("append").save(CONTROL)
    rep.add(f"{batch_id} [{start}..{end}] {mode:30s} inserted={metrics.get('numTargetRowsInserted', 0):>7,} "
            f"updated={metrics.get('numTargetRowsUpdated', 0):>5,}  table rows={total:,}  "
            f"distinct ids={distinct:,}  duplicates={total - distinct}")
    return total, distinct


rep.h("Batch processing")
for b in BATCHES:
    process(*b)

rep.h("Idempotency: re-run batch b3 and b4")
before = spark.read.format("delta").load(INCR).count()
process(*BATCHES[2])
process(*BATCHES[3])
after = spark.read.format("delta").load(INCR).count()
rep.add(f"rows before re-run: {before:,}   after re-run: {after:,}   "
        f"=> {'NO duplicates created' if before == after else 'DUPLICATES!'}")
rep.data["idempotent"] = before == after

rep.h("Late correction arrives: one b3 record changes, re-run b3")
# Simulate a corrected source record by updating the landing data in a temp view
# and merging it: only that row is updated.
one = (spark.read.format("delta").load(INCR).filter("_batch_id = 'b3' AND results = 'Fail'")
       .limit(1).first())
corr = (spark.read.format("delta").load(INCR).filter(F.col("inspection_id") == one.inspection_id)
        .withColumn("results", F.lit("Pass w/ Conditions"))
        .withColumn("_row_hash", F.sha2(F.lit("corrected"), 256)))
tgt = DeltaTable.forPath(spark, INCR)
(tgt.alias("t").merge(corr.alias("s"), "t.inspection_year = s.inspection_year AND t.inspection_id = s.inspection_id")
    .whenMatchedUpdateAll(condition="t._row_hash <> s._row_hash").whenNotMatchedInsertAll().execute())
m = spark.sql(f"DESCRIBE HISTORY delta.`{INCR}` LIMIT 1").select("operationMetrics").first()[0]
rep.add(f"correction merge: updated={m.get('numTargetRowsUpdated')} inserted={m.get('numTargetRowsInserted')}")
rep.add(f"rows: {spark.read.format('delta').load(INCR).count():,}")

rep.df("Control table", spark.read.format("delta").load(CONTROL).orderBy("processed_at"), 20, 0)
rep.save_df_csv("incremental_control", spark.read.format("delta").load(CONTROL).orderBy("processed_at"))
rep.df("Rows per batch id", spark.read.format("delta").load(INCR).groupBy("_batch_id").count()
       .orderBy("_batch_id"), 10)
hist = spark.sql(f"DESCRIBE HISTORY delta.`{INCR}`").select(
    "version", "operation",
    *[F.col("operationMetrics")[k].alias(k) for k in
      ["numSourceRows", "numTargetRowsInserted", "numTargetRowsUpdated",
       "numTargetRowsCopied", "numTargetFilesAdded", "numOutputRows"]])
rep.df("History (MERGE metrics)", hist, 20, 0)

rep.write()
spark.stop()
