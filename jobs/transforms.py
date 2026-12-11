"""Bronze -> Silver cleaning logic, shared by the full pipeline (02) and the
incremental pipeline (05) so both produce identical Silver records."""
from pyspark.sql import Window
from pyspark.sql import functions as F

VALID_RESULTS = ["Pass", "Pass w/ Conditions", "Fail", "No Entry", "Not Ready",
                 "Out of Business", "Business Not Located"]
MIN_DATE = "2010-01-01"   # the dataset starts in January 2010

# Regex for one violation item, e.g.
#   "39. CONTAMINATION PREVENTED ... - Comments: INTERIOR OF ICE MACHINE ..."
VIOL_RE = r"^\s*(\d+)\.\s*(.*?)(?:\s+-\s+Comments:\s*(.*))?\s*$"


def _clean_text(c):
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))


def standardize(bronze):
    """Types, trimming and value normalisation. No rows are removed here."""
    df = bronze
    for c in ["dba_name", "aka_name", "facility_type", "risk", "address", "city",
              "state", "zip", "inspection_type", "results", "violations"]:
        df = df.withColumn(c, _clean_text(c))

    city = F.upper(F.col("city"))
    df = (df
          .withColumn("dba_name", F.upper("dba_name"))
          .withColumn("aka_name", F.upper("aka_name"))
          .withColumn("address", F.upper("address"))
          # many misspellings: CHCHICAGO, CHICAGOCHICAGO, CHICAGOI, chicago ...
          .withColumn("city", F.when(city.rlike("^CH.*CAG"), "CHICAGO").otherwise(city))
          .withColumn("state", F.upper("state"))
          .withColumn("zip", F.when(F.col("zip").rlike(r"^\d{5}"),
                                    F.substring("zip", 1, 5)))
          .withColumn("facility_type",
                      F.coalesce(F.initcap(F.lower("facility_type")), F.lit("Unknown")))
          .withColumn("risk_level",
                      F.when(F.col("risk").startswith("Risk 1"), "High")
                       .when(F.col("risk").startswith("Risk 2"), "Medium")
                       .when(F.col("risk").startswith("Risk 3"), "Low")
                       .when(F.col("risk") == "All", "All")
                       .otherwise("Unknown"))
          .withColumn("inspection_type_group",
                      F.when(F.lower("inspection_type").contains("re-insp")
                             | F.lower("inspection_type").contains("reinsp"), "Re-inspection")
                       .when(F.lower("inspection_type").startswith("canvass"), "Canvass")
                       .when(F.lower("inspection_type").contains("complaint"), "Complaint")
                       .when(F.lower("inspection_type").contains("license"), "License")
                       .when(F.lower("inspection_type").contains("poison")
                             | F.lower("inspection_type").contains("food"), "Suspected Food Poisoning")
                       .when(F.col("inspection_type").isNull(), "Unknown")
                       .otherwise("Other"))
          .withColumn("inspection_dt",
                      F.coalesce(F.col("inspection_dt"),
                                 F.to_date("inspection_date", "MM/dd/yyyy")))
          .withColumn("inspection_year", F.year("inspection_dt"))
          .withColumn("inspection_month", F.month("inspection_dt"))
          # coordinates outside the Chicago area are treated as missing
          .withColumn("geo_ok", F.col("latitude").between(41.6, 42.1)
                      & F.col("longitude").between(-88.0, -87.5))
          .withColumn("latitude", F.when(F.col("geo_ok"), F.col("latitude")))
          .withColumn("longitude", F.when(F.col("geo_ok"), F.col("longitude")))
          .drop("geo_ok", "location"))

    # Violations: "item | item | item" -> array of structs
    items = F.expr(r"filter(transform(split(violations, '\\s+\\|\\s+'), x -> trim(x)), x -> x <> '')")
    parsed = F.transform(items, lambda x: F.struct(
        F.regexp_extract(x, VIOL_RE, 1).cast("int").alias("number"),
        F.regexp_extract(x, VIOL_RE, 2).alias("title"),
        F.regexp_extract(x, VIOL_RE, 3).alias("comments")))
    df = (df.withColumn("violation_items", F.when(F.col("violations").isNotNull(), parsed)
                                            .otherwise(F.array()))
            .withColumn("violation_count", F.size("violation_items"))
            .withColumn("violation_numbers",
                        F.array_sort(F.array_distinct(F.transform("violation_items",
                                                                   lambda v: v["number"]))))
            # violation numbering changed on 2018-07-01 (new Chicago food code)
            .withColumn("code_version",
                        F.when(F.col("inspection_dt") < F.lit("2018-07-01").cast("date"),
                               "pre-2018-07").otherwise("2018-07+")))
    return df


def quality_rules():
    """name -> (condition that is TRUE when the record VIOLATES the rule, critical?)"""
    return {
        "inspection_id_missing": (F.col("inspection_id").isNull(), True),
        "inspection_date_invalid": (F.col("inspection_dt").isNull()
                                    | (F.col("inspection_dt") < F.lit(MIN_DATE).cast("date"))
                                    | (F.col("inspection_dt") > F.current_date()), True),
        "result_invalid": (F.col("results").isNull()
                           | ~F.col("results").isin(VALID_RESULTS), True),
        "dba_name_missing": (F.col("dba_name").isNull(), True),
        # warnings: record kept in Silver but flagged
        "license_missing_or_zero": (F.col("license_no").isNull()
                                    | (F.col("license_no") <= 0), False),
        "zip_missing_or_invalid": (F.col("zip").isNull(), False),
        "geo_missing_or_outside_chicago": (F.col("latitude").isNull(), False),
        "risk_unknown": (F.col("risk_level") == "Unknown", False),
        "facility_type_unknown": (F.col("facility_type") == "Unknown", False),
        "violation_unparsed": (F.exists("violation_items", lambda v: v["number"].isNull()), False),
    }


def apply_quality(df):
    """Adds dq_errors (critical) and dq_warnings arrays."""
    rules = quality_rules()
    errs = [F.when(cond, F.lit(n)) for n, (cond, crit) in rules.items() if crit]
    warns = [F.when(cond, F.lit(n)) for n, (cond, crit) in rules.items() if not crit]
    return (df.withColumn("dq_errors", F.filter(F.array(*errs), lambda x: x.isNotNull()))
              .withColumn("dq_warnings", F.filter(F.array(*warns), lambda x: x.isNotNull())))


def deduplicate(df):
    """One row per inspection_id. Exact duplicates and re-published rows share
    the id; keep the most complete one (most violations, latest ingestion)."""
    order = [F.col("violation_count").desc()]
    if "_ingested_at" in df.columns:
        order.append(F.col("_ingested_at").desc())
    w = Window.partitionBy("inspection_id").orderBy(*order)
    return (df.withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1").drop("_rn"))


SILVER_COLUMNS = [
    "inspection_id", "license_no", "dba_name", "aka_name", "facility_type",
    "risk", "risk_level", "address", "city", "state", "zip", "latitude",
    "longitude", "inspection_dt", "inspection_year", "inspection_month",
    "inspection_type", "inspection_type_group", "results", "violations",
    "violation_items", "violation_count", "violation_numbers", "code_version",
    "dq_warnings",
]


def bronze_to_silver(bronze):
    """Returns (silver_df, quarantine_df). Silver is deduplicated."""
    checked = apply_quality(standardize(bronze))
    valid = checked.filter(F.size("dq_errors") == 0)
    invalid = checked.filter(F.size("dq_errors") > 0)
    silver = deduplicate(valid).select(*SILVER_COLUMNS)
    return silver, invalid


def explode_violations(silver):
    return (silver.select("inspection_id", "license_no", "inspection_dt",
                          "inspection_year", "facility_type", "risk_level",
                          "results", "code_version",
                          F.posexplode("violation_items").alias("pos", "v"))
                  .select("inspection_id", "license_no", "inspection_dt",
                          "inspection_year", "facility_type", "risk_level",
                          "results", "code_version",
                          F.col("pos").alias("item_pos"),
                          F.col("v.number").alias("violation_number"),
                          F.upper(F.trim(F.col("v.title"))).alias("violation_title"),
                          F.col("v.comments").alias("comments")))
