# Chicago Food Inspections: Spark Lakehouse Pipeline: Report

Every number below comes from the job outputs in [`results/`](results/): `results/0N_*.txt` (full text
outputs, schemas and `explain("formatted")` plans), `results/*.json` (timings and sizes), `results/*.csv`
(query results), `results/logs/` (full spark-submit logs) and `results/charts/`. Each section links the
file it comes from.

## 0. Environment and dataset

| Item | Value |
|---|---|
| Cluster | Docker: HDFS 3.2.1 (1 namenode, 3 datanodes, replication 3), Spark 3.5.7 standalone, **1 worker, 1 core, 1 GiB** |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.1` (loaded with `--packages`) |
| Driver | `spark-master` container, `spark-submit --master spark://spark-master:7077` (see `run.ps1`) |
| Dataset | City of Chicago *Food Inspections* (`4ijn-s7e5`), CSV export URL from the assignment |
| Download date | **2026-12-11 18:47 UTC** |
| Selected range | **Full dataset**: 319,710 inspections, 2010-01-04 to 2026-12-09, 17 columns, 341.4 MiB |
| Location | `hdfs://namenode:9000/food/raw/food_inspections.csv` |

Time measurements: every query is run once as a warm-up and then 3 times; the **median** is reported.
Every run builds a fresh DataFrame. Re-collecting the *same* DataFrame lets adaptive query execution reuse
its finished shuffle stages, and an early version of the harness timed runs 2 and 3 at 0.07 s that way, so
it was corrected (see `time_action` in `jobs/common.py`). The cluster has a single executor core, so the
absolute times are small and the ratios are what matter.

---

## 1. CSV to Parquet and query comparison ([01_csv_to_parquet.txt](results/01_csv_to_parquet.txt))

### 1.1 Explicit schema

`jobs/common.py` defines `RAW_SCHEMA` (17 fields: `inspection_id` and `license_no` integers, `latitude` and
`longitude` doubles, the rest strings). The CSV is read with `multiLine=true` and `escape='"'`, because the
`violations` text contains embedded newlines and quotes. The date is kept as a string in the raw schema and
parsed explicitly with `to_date(inspection_date, 'MM/dd/yyyy')`, so a malformed date becomes a data-quality
finding instead of a silent null.

```
root
 |-- inspection_id: integer      |-- zip: string
 |-- dba_name: string            |-- inspection_date: string
 |-- aka_name: string            |-- inspection_type: string
 |-- license_no: integer         |-- results: string
 |-- facility_type: string       |-- violations: string
 |-- risk: string                |-- latitude: double
 |-- address / city / state: string   |-- longitude: double   |-- location: string
```

### 1.2 Parquet with partitioning

* Derived columns: `inspection_dt` (date) and `inspection_year`.
* Layout: `partitionBy("inspection_year")`, written after `repartition("inspection_year")`, so each year is
  exactly one file (17 partitions, 15k to 23k rows each). That is the right granularity for 320k rows; month
  partitions would give about 200 tiny files.
* A flat (unpartitioned) copy is kept as the baseline for the pruning experiment.

| Storage (one HDFS replica) | Size | % of CSV |
|---|---:|---:|
| CSV | 341.4 MiB | 100 % |
| Parquet, year-partitioned, snappy | 108.9 MiB | 31.9 % |
| Parquet, flat, snappy | 97.5 MiB | 28.6 % |

The partitioned copy is about 11 MiB larger because each of the 17 files carries its own dictionaries and
footer, and dictionaries compress better over the whole dataset.

### 1.3 Three equivalent queries

The same function is applied to both sources (`q1`, `q2`, `q3` in `jobs/01_csv_to_parquet.py`). On CSV,
`inspection_year` has to be computed from the date string at query time.

| Query | CSV (s) | Parquet (s) | Speed-up |
|---|---:|---:|---:|
| Q1: outcome counts per year | 2.23 | 0.57 | 3.9× |
| Q2: fail % by facility type for high-risk places | 1.99 | 0.61 | 3.3× |
| Q3: 2024 failures by ZIP (selective) | 1.90 | 0.24 | **7.9×** |

![csv vs parquet](results/charts/csv_vs_parquet.png)

The plans show why (excerpt for Q3):

```
CSV                                           Parquet
(1) Scan csv                                  (1) Scan parquet
Batched: false                                Batched: true                     <- vectorised reader
PushedFilters: [EqualTo(results,Fail)]        PartitionFilters: [(inspection_year = 2024)]   <- 1 of 17 files
ReadSchema: zip, inspection_date, results     PushedFilters: [EqualTo(results,Fail)]
(2) Filter year(gettimestamp(inspection_date  ReadSchema: zip, results
     , MM/dd/yyyy)) = 2024
```

* **CSV** must tokenise every line of the 341 MiB file on one core. It is also not splittable with
  `multiLine`, so it is read as a single task. The year is parsed from text for every row.
* **Parquet** reads only the needed columns (column pruning), in batches (vectorised), and Q3 additionally
  skips 16 of 17 year directories (`PartitionFilters`). That is why the selective query gains the most.

### 1.4 Compression codecs

Same data, flat layout. The scan reads the large `violations` column (`max(length(violations))`), so the
decompression cost is part of the measurement.

| Codec | Size | % of CSV | Write (s) | Scan, median (s) |
|---|---:|---:|---:|---:|
| uncompressed | 278.0 MiB | 81.4 % | 3.90 | 2.40 |
| snappy (default) | 97.5 MiB | 28.6 % | 4.54 | 2.39 |
| gzip | 55.9 MiB | 16.4 % | **12.34** | 2.68 |
| zstd | **49.3 MiB** | **14.4 %** | 3.63 | **2.26** |

* Parquet's own encodings (dictionary, RLE) already beat raw CSV; a codec shrinks the result 3 to 6 times
  more.
* **gzip** gives a good ratio but is about 3× slower to write and the slowest to read.
* **zstd** gives the smallest files (half of snappy) at snappy-like speed, so it is the best choice for this
  text-heavy dataset. Snappy remains a safe default when CPU is the bottleneck.

---

## 2. Lakehouse pipeline ([02_lakehouse.txt](results/02_lakehouse.txt))

```
CSV (HDFS) -> Parquet (year partitions) -> Bronze Delta -> Silver Delta (+ quarantine, dq_results, silver_violations) -> Gold Delta (8 tables)
```

### 2.1 Bronze

* Bronze is the Parquet data as it arrived, plus `_ingested_at`, `_source_file` and `_batch_id`, partitioned
  by `inspection_year`. It is append-only.
* The city's file turned out to be **already clean**: 0 duplicate ids, 0 invalid dates or results. A
  quarantine that never receives a record would prove nothing, so the job **appends a clearly labelled
  synthetic batch** (`_batch_id = 'synthetic-faulty-feed'`, 530 rows built from real 2025 records) that
  imitates typical feed problems:

| Synthetic records | Problem they imitate |
|---|---|
| 300 | exact re-sent rows |
| 100 | re-published rows with one extra violation appended (a correction) |
| 20 | null `inspection_id` |
| 20 | impossible date `13/45/2025` |
| 20 | date in the future (`01/01/2031`) |
| 20 | invalid result `PASSED??` |
| 20 | blank DBA name |
| 30 | `"  RESTAURANT "`, city `chicagochicago`, ZIP `6060` (inconsistent formatting) |

Bronze history: version 0 is a WRITE of 319,710 rows; version 1 is a WRITE (append) of 530 rows, for a
total of 320,240.

### 2.2 Silver: cleaning and transformation (`jobs/transforms.py`)

| Issue | Handling |
|---|---|
| Data types | Dates parsed (`inspection_dt`), year and month derived, ids as integers |
| Whitespace and empty strings | trimmed; `''` becomes `NULL` |
| Inconsistent values | names and addresses upper-cased; facility type title-cased (`RESTAURANT`/`restaurant` become `Restaurant`); city spellings matching `^CH.*CAG` (CHCHICAGO, CHICAGOCHICAGO, …) become `CHICAGO`; ZIP must be 5 digits |
| Missing values | `facility_type` NULL becomes `Unknown`; risk normalised to `High`/`Medium`/`Low`/`All`/`Unknown`; coordinates outside the Chicago bounding box become NULL |
| Inspection type | 100+ free-text values grouped into Canvass / Complaint / License / Re-inspection / Suspected Food Poisoning / Other |
| Duplicates | one row per `inspection_id` (window `row_number`), keeping the most complete row (most violations, then latest ingestion) |
| Violations | `"38. TITLE - Comments: … \| 55. …"` is split on `\|` and each item parsed with a regex into `array<struct<number,title,comments>>`, plus `violation_count`, `violation_numbers` and `code_version`. The code numbering changed on 2018-07-01 (new Chicago food code), so violation numbers are only comparable within one `code_version`. |
| Exploded table | `silver_violations`: one row per cited violation (1,033,956 rows) |

Parsed sample:

```
|inspection_id| results          |violation_count|violation_numbers     |first_violation_title                             |
|2015566      |Pass w/ Conditions|3              |[3, 5, 58]            |MANAGEMENT, FOOD EMPLOYEE AND CONDITIONAL EMPLO...|
|2015575      |Pass w/ Conditions|6              |[3, 5, 10, 49, 53, 55]|MANAGEMENT, FOOD EMPLOYEE AND CONDITIONAL EMPLO...|
```

### 2.3 Data-quality checks ([dq_results.csv](results/dq_results.csv))

Rules are declared once in `quality_rules()`. **Critical** rules send the record to the quarantine table
`quarantine_inspections`, with the list of failed rules in `dq_errors` and a `_run_id`. **Warning** rules
keep the record but list the problems in `dq_warnings`. A summary of each run is appended to the Delta table
`dq_results`.

| rule | severity | failed | % |
|---|---|---:|---:|
| inspection_id_missing | critical | 20 | 0.006 |
| inspection_date_invalid (unparseable, before 2010, or future) | critical | 40 | 0.012 |
| result_invalid | critical | 20 | 0.006 |
| dba_name_missing | critical | 20 | 0.006 |
| license_missing_or_zero | warning | 865 | 0.27 |
| zip_missing_or_invalid | warning | 72 | 0.022 |
| geo_missing_or_outside_chicago | warning | 1,066 | 0.333 |
| risk_unknown | warning | 90 | 0.028 |
| facility_type_unknown | warning | 5,365 | 1.675 |
| violation_unparsed | warning | 0 | 0 |
| duplicate_inspection_id_rows | dedup | 529 | 0.165 |
| exact_duplicate_rows | dedup | 300 | 0.094 |

Result: Bronze 320,240 rows became **Silver 319,710 + quarantine 100 + removed duplicates 430**. The counts
reconcile exactly: 300 exact + 100 corrected + 30 re-formatted rows. All 100 corrected rows survived in
their corrected form ("Re-published rows kept in Silver with the correction: 100 of 100"), and the
`chicagochicago` rows appear in Silver as `CHICAGO` / `Restaurant`. Every warning rule except
`violation_unparsed` fires on the city's own data, not only on the synthetic rows.

### 2.4 Constraints on Silver

```sql
ALTER TABLE delta.`.../silver_inspections` ADD CONSTRAINT id_not_null  CHECK (inspection_id IS NOT NULL);
ALTER TABLE ... ADD CONSTRAINT date_not_null CHECK (inspection_dt IS NOT NULL);
ALTER TABLE ... ADD CONSTRAINT valid_result  CHECK (results IN ('Pass','Pass w/ Conditions','Fail','No Entry','Not Ready','Out of Business','Business Not Located'));
ALTER TABLE ... ADD CONSTRAINT non_negative_violations CHECK (violation_count >= 0);
```

Job 03 then tries to append a row with `results='Maybe'` to Silver. It is rejected:
`DeltaInvariantViolationException: [DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint valid_result (...) violated by row with values: ...`

### 2.5 Gold tables (`/food/delta/gold/<name>`)

| Table | Rows | Purpose |
|---|---:|---|
| kpi_summary | 1 | headline KPIs |
| outcomes_by_month | 204 | Pass / Conditional / Fail per year-month, fail rate |
| outcomes_by_risk | 5 | outcome mix and average violations per risk level |
| outcomes_by_facility_type | 11 | facility types with ≥ 1,000 inspections |
| outcomes_by_zip | 58 | fail rate and centroid per ZIP (≥ 500 inspections) |
| outcomes_by_inspection_type | 7 | fail rate per inspection type group |
| top_violations | 110 | citations and % in failed inspections per violation and code version |
| repeat_failures | 49,468 | inspections and fails per establishment (license) |

Layer sizes: Bronze 109.2 MiB, Silver 183.3 MiB (larger, because the parsed `violation_items` array is
stored next to the raw text), silver_violations 79.9 MiB, Gold 1.0 MiB.

---

## 3. Delta Lake operations ([03_delta_operations.txt](results/03_delta_operations.txt))

These were run on `demo_ops`, a table built from Silver's 2025–2026 records, so the main tables stay intact.

| Version | Operation | Evidence |
|---|---|---|
| 0 | CREATE (H1 2025) | 9,925 rows |
| 1 | **APPEND** (H2 2025) | 19,205 rows |
| 2 | **MERGE** (upsert) of 25 corrections + 40 new inspections | `numSourceRows=65, numTargetRowsUpdated=25, numTargetRowsInserted=40`; 19,245 rows |
| — | Append with an extra column, **without** `mergeSchema` | rejected: `[_LEGACY_ERROR_TEMP_DELTA_0007] A schema mismatch detected…` (schema enforcement) |
| 3 | **Schema evolution**: same append with `mergeSchema=true` | new column `inspector_note`; old rows read it as NULL (19,245), new rows have the value (10) |
| 4 | **ADD CONSTRAINT** `valid_row CHECK (violation_count >= 0 AND results IS NOT NULL)` | — |
| — | Append of rows with `violation_count = -1` | rejected: `[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint valid_row … violated`; row count unchanged (19,255) |
| 5 | DELETE `results = 'Out of Business'` | 17,969 rows |
| 6 | RESTORE TO VERSION 1 | 19,205 rows |

**Time travel**: `versionAsOf` 0 to 5 returns 9,925 / 19,205 / 19,245 / 19,255 / 19,255 / 17,969 rows;
`timestampAsOf` at version 0's commit returns 9,925. One merged record before and after the change:

```
versionAsOf 1:  |2609946|Pass w/ Conditions|13|
current:        |2609946|Pass              |0 |
```

The SQL form `SELECT … FROM delta.\`…\` VERSION AS OF 0` is also shown. The full `DESCRIBE HISTORY` output,
with operation parameters and metrics, is in the text output and in
[delta_demo_history.csv](results/delta_demo_history.csv).

---

## 4. Analysis and KPIs ([04_analysis.txt](results/04_analysis.txt))

KPIs use only inspections whose result is Pass, Pass w/ Conditions or Fail (274,366 inspections, 44,121
establishments).

| KPI | Definition | Value |
|---|---|---:|
| K1 Pass rate | (Pass + Pass w/ Conditions) / inspections | **77.57 %** (conditional 17.24 %) |
| K1 Fail rate | Fail / inspections | **22.43 %** |
| K2 Fail rate by risk | High / Medium / Low | 21.84 % / 22.51 % / **29.03 %** |
| K3 Avg violations per inspection | all / failed only | 3.75 / 6.25 |
| K4 Re-inspection pass rate | re-inspections not failed | **90.22 %** |
| K5 Complaint vs canvass fail rate | complaint-driven vs routine | 29.95 % vs 22.63 % |
| K6 Repeat-failure share | establishments with ≥ 3 failed inspections | **15.78 %** (47.44 % never failed) |

### 4.1 Outcomes by time, risk, facility type and location

![by year](results/charts/outcomes_by_year.png)

![by risk](results/charts/fail_by_risk.png) ![facility](results/charts/fail_by_facility_type.png)

![zip](results/charts/fail_by_zip.png)

### 4.2 Violations

![top violations](results/charts/top_violations.png)
![violations vs fail](results/charts/violations_vs_fail.png)

### 4.3 Findings

1. **The 2018 food-code change shows up in the data and must be handled before analysing trends.** From
   July 2018 the share of *Pass w/ Conditions* jumped from about 12 % to 49 % (2019), then settled at about
   14 % by 2025. The fail rate stayed between 21 % and 25 % in every year. Violation numbers were also
   re-assigned (old #34 "floors" vs new #55 "physical facilities"), which is why `code_version` is a Silver
   column and every violation query is split by it. Source: `kpi_by_year.csv`,
   `top_violations_old_code.csv`.
2. **The number of violations predicts failure, and pests are the strongest single signal.** Fail rate rises
   steadily from 3.5 % with 0 violations to 61.6 % with 10 or more. Of inspections citing #38 *Insects,
   rodents & animals*, 68.4 % fail (the old-code rodent violation #18: 97.5 %). The most common pair in
   failed inspections is #38 + #55 (9,651 inspections). Inadequate hand-washing sinks (#10, 51.6 %) is the
   most failure-linked of the frequent violations. Source: `violation_count_vs_result.csv`,
   `violations_most_linked_to_fail.csv`, `violation_pairs_in_failures.csv`.
3. **"Low risk" establishments fail more often than high-risk ones** (29.0 % vs 21.8 %), and the gap holds
   within every inspection type: low-risk complaint inspections fail 41.5 % vs 29.7 % for high-risk. Part of
   the gap is mix: 39 % of low-risk inspections are licence inspections, which fail 34 % overall. The
   rest suggests that rarely-inspected places drift. Source: `outcome_mix_by_risk_type.csv`.
4. **Location matters.** South- and west-side ZIPs fail more than twice as often as downtown: 60619 29.7 %,
   60628 28.4 %, 60620 28.3 % against 60666 (O'Hare) 12.5 %, 60606 14.2 %, 60601 15.1 %. Source:
   `outcomes_by_zip_top/bottom.csv`.
5. **Follow-up works, but a persistent group remains.** 90 % of re-inspections pass, and after a failure
   the next inspection fails only 11.7 % of the time (vs 22.4 % after a Pass). Still, 15.8 % of
   establishments have failed three or more times. Licence (34.3 %) and complaint (30.0 %) inspections fail
   far more than routine canvasses (22.6 %). Source: `fail_after_fail.csv`,
   `outcomes_by_inspection_type.csv`.
6. Seasonality is mild: the fail rate peaks in August (23.9 %) and is lowest in December (19.7 %).
   Inspections happen almost only on weekdays (12 on Sundays in 17 years). Source:
   `outcomes_by_month_avg.csv`, `outcomes_by_weekday.csv`.

---

## 5. Incremental processing ([05_incremental.txt](results/05_incremental.txt))

The data is split into four date-based batches and processed with the same `bronze_to_silver` logic as the
full pipeline, into `incremental_silver`:

| Batch | Dates | Mode | Inserted | Updated | Table rows | Duplicates |
|---|---|---|---:|---:|---:|---:|
| b1 | 2010-01-01 – 2017-12-31 | initial load | 163,484 | 0 | 163,484 | 0 |
| b2 | 2018-01-01 – 2021-12-31 | incremental MERGE | 67,234 | 0 | 230,718 | 0 |
| b3 | 2022-01-01 – 2024-12-31 | incremental MERGE | 54,425 | 0 | 285,143 | 0 |
| b4 | 2025-01-01 – today | incremental MERGE | 34,567 | 0 | 319,710 | 0 |
| b3 (re-run) | | no changes, **no commit** | 0 | 0 | 319,710 | 0 |
| b4 (re-run) | | no changes, **no commit** | 0 | 0 | 319,710 | 0 |
| correction | 1 changed b3 record | MERGE | 0 | **1** | 319,710 | 0 |

How re-runs are kept idempotent:

1. Every Silver row gets a content hash `_row_hash = sha2(id ‖ results ‖ violations ‖ date ‖ risk ‖ facility_type ‖ name)`.
2. **Change detection**: `left_anti` join of the batch against the target on `(inspection_id, _row_hash)`,
   so rows already stored unchanged drop out.
3. **MERGE** on `t.inspection_year = s.inspection_year AND t.inspection_id = s.inspection_id`, with
   `whenMatchedUpdateAll(condition = "t._row_hash <> s._row_hash")` and `whenNotMatchedInsertAll()`. The
   year predicate lets Delta prune target partitions.

A re-run therefore finds 0 changed rows and Delta **creates no new table version**: history ends at version
4, the single-row correction. An earlier version without step 2 also produced no duplicates, but each
re-run rewrote every file it touched (`numTargetRowsCopied = 54,425` for b3). Each batch is recorded in the
Delta control table `incremental_control` ([incremental_control.csv](results/incremental_control.csv)).

---

## 6. Optimisation ([06_optimization.txt](results/06_optimization.txt))

![optimisations](results/charts/optimizations.png)

| Technique | Before | After | Gain |
|---|---:|---:|---:|
| A. Partition pruning (2024 query, flat Parquet without row-group pushdown → year-partitioned) | 1.01 s | 0.37 s | 2.7× |
| B. Caching (4 queries on the same filtered Silver subset) | 5.01 s | 0.55 s (+1.32 s one-off fill) | 9.1× |
| C. Broadcast join (1.03 M violations × 110-row dimension) | 1.59 s (sort-merge) | 1.07 s (broadcast) | 1.5× |
| D. Shuffle partitions (groupBy, AQE off) | 1.55 s (200) | 0.74 s (8) | 2.1× |

**A. Partition pruning.** The plan of the partitioned scan contains
`PartitionFilters: [isnotnull(inspection_year), (inspection_year = 2024)]`, and the scan metrics confirm it:
**6.8 MB read instead of 102.3 MB** (1 of 17 partitions). With Parquet filter pushdown *on*, the flat file
is almost as fast (0.46 s). Its `PushedFilters: [EqualTo(inspection_year,2024)]` lets the reader skip row
groups using min/max statistics, and since the file is ordered by date, most row groups are skipped anyway.
Turning pushdown off (no `PushedFilters` in the plan) shows the cost without either mechanism. Partitioning
gives the skip for free regardless of file order. The same query on the Delta Silver table also prunes
(`PreparedDeltaFileIndex … PartitionFilters`) but takes 0.89 s, because of Delta log/snapshot work and
Silver's wider rows.

**B. Caching.** With the cache, the plan reads `InMemoryTableScan → InMemoryRelation` instead of
`Scan parquet → Filter → Project`. The cached subset is 3.0 MiB of compressed columnar data in 4
partitions. The one-off fill (1.32 s) pays off from the first reuse. This only works because the subset is
small; caching all of Silver in a 1 GiB executor would evict blocks and slow things down.

**C. Broadcast join.** With broadcasting disabled the plan is
`SortMergeJoin ← Sort ← Exchange` on **both** sides, so the 1 M-row fact table is shuffled and sorted. With
`broadcast(dim)` it becomes `BroadcastHashJoin Inner BuildRight ← BroadcastExchange`: the 110-row dimension
is shipped once and the fact side is streamed with no shuffle or sort. (With default settings, Spark and AQE
choose the broadcast automatically below `autoBroadcastJoinThreshold`; the "before" case had to disable it
explicitly.)

**D. Shuffle partitions.** The physical plans are identical (`HashAggregate ← Exchange ← HashAggregate`);
only the `Exchange` partition count differs (200 vs 8 output partitions). With one executor core, 200 tiny
reduce tasks are pure scheduling overhead. This is why the jobs set `spark.sql.shuffle.partitions=8` and
keep AQE on: AQE's `AQEShuffleRead … coalesced`, visible in the job 01 plans, merges small partitions
automatically.

---

## 7. Engineering notes and problems met

* **Lab setup fix**: `docker-compose.spark.yml` pointed to the external network `docker-hadoop-demo_default`,
  but the compose project lives in `docker-hadoop`, whose network is `docker-hadoop_default`. The network
  name was corrected and the Spark image built (`cluster/` holds the configuration used).
* **Memory (1 GiB executor)**: the first Silver write failed with
  `SparkOutOfMemoryError: Unable to acquire 65536 bytes of memory`. The cached DQ DataFrame competed with
  the dedup window's sort of whole rows (long violation text). Fix: persist the profile with `DISK_ONLY`,
  release it before the write, and use 32 shuffle partitions for the dedup stage.
* **Timing harness**: see section 0 (AQE shuffle-stage reuse made repeated `collect()` look 30–50× faster).
* **The data was cleaner than expected**: the dedup and quarantine logic was demonstrated with a labelled
  synthetic batch (section 2.1), clearly marked and never mixed in silently. Its invalid rows are
  quarantined and its exact duplicates removed. The 130 synthetic versions that win dedup *replace* the
  original rows of the same inspections, so inspection counts and outcomes are unchanged. Their only effect
  on the analysis is 100 extra #55 citations among 1.03 M violation rows (< 0.01 %), plus 30 ZIPs
  set to NULL.
