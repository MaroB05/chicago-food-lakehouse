"""Task 4: KPIs, outcome analysis, violation patterns, findings.
Small result sets are saved as CSV for the charts (make_charts.py)."""
from pyspark.sql import functions as F

from common import GOLD, SILVER, SILVER_VIOL, Report, spark_session

spark = spark_session("04-analysis")
rep = Report("04_analysis")

spark.read.format("delta").load(SILVER).createOrReplaceTempView("silver")
spark.read.format("delta").load(SILVER_VIOL).createOrReplaceTempView("silver_violations")
for t in ["kpi_summary", "outcomes_by_month", "outcomes_by_risk", "outcomes_by_facility_type",
          "outcomes_by_zip", "outcomes_by_inspection_type", "top_violations", "repeat_failures"]:
    spark.read.format("delta").load(f"{GOLD}/{t}").createOrReplaceTempView(f"gold_{t}")

OUTCOME = "results IN ('Pass', 'Pass w/ Conditions', 'Fail')"


def run(name, sql, n=30, save=True):
    df = spark.sql(sql)
    rep.df(name, df, n, 0)
    if save:
        rep.save_df_csv(name, df)
    return df


# ------------------------------------------------------------ KPIs
rep.h("KPIs")
rep.add("""KPI definitions (only Pass / Pass w/ Conditions / Fail inspections):
  K1 pass rate              = (Pass + Pass w/ Conditions) / inspections
  K2 fail rate by risk      = Fail / inspections, per risk level
  K3 avg violations         = mean violations cited per inspection (and per failed one)
  K4 re-inspection pass rate= share of re-inspections that do not fail
  K5 complaint vs canvass   = fail rate of complaint-driven vs routine canvass inspections
  K6 repeat-failure share   = % of establishments with >= 3 failed inspections""")
run("kpi_summary", "SELECT * FROM gold_kpi_summary")
run("kpi_fail_rate_by_risk",
    "SELECT * FROM gold_outcomes_by_risk ORDER BY CASE risk_level WHEN 'High' THEN 1 "
    "WHEN 'Medium' THEN 2 WHEN 'Low' THEN 3 ELSE 4 END")
run("kpi_repeat_failures", """
    SELECT COUNT(*) AS establishments,
           SUM(CASE WHEN fails >= 3 THEN 1 ELSE 0 END) AS with_3plus_fails,
           ROUND(AVG(CASE WHEN fails >= 3 THEN 1 ELSE 0 END)*100, 2) AS repeat_failure_pct,
           ROUND(AVG(CASE WHEN fails = 0 THEN 1 ELSE 0 END)*100, 2) AS never_failed_pct
    FROM gold_repeat_failures""")
run("kpi_by_year", f"""
    SELECT inspection_year,
           SUM(inspections) AS inspections,
           ROUND(SUM(pass + pass_w_conditions) / SUM(inspections) * 100, 2) AS pass_rate_pct,
           ROUND(SUM(fail) / SUM(inspections) * 100, 2) AS fail_rate_pct,
           ROUND(SUM(pass_w_conditions) / SUM(inspections) * 100, 2) AS cond_pct
    FROM gold_outcomes_by_month GROUP BY inspection_year ORDER BY inspection_year""", 40)

# ------------------------------------------------- outcomes analysis
rep.h("Outcomes by time, risk, facility type, location")
run("outcomes_by_month_avg", """
    SELECT inspection_month, ROUND(AVG(fail_rate_pct), 2) AS avg_fail_rate_pct,
           ROUND(AVG(inspections), 0) AS avg_inspections
    FROM gold_outcomes_by_month WHERE inspection_year BETWEEN 2011 AND 2025
    GROUP BY inspection_month ORDER BY inspection_month""")
run("outcomes_by_weekday", f"""
    SELECT date_format(inspection_dt, 'E') AS weekday, dayofweek(inspection_dt) AS d,
           COUNT(*) AS inspections,
           ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2) AS fail_pct
    FROM silver WHERE {OUTCOME} GROUP BY 1, 2 ORDER BY d""")
run("outcomes_by_facility_type",
    "SELECT * FROM gold_outcomes_by_facility_type ORDER BY fail_pct DESC", 25)
run("outcomes_by_inspection_type",
    "SELECT * FROM gold_outcomes_by_inspection_type ORDER BY inspections DESC")
run("outcomes_by_zip_top", "SELECT * FROM gold_outcomes_by_zip ORDER BY fail_pct DESC LIMIT 10")
run("outcomes_by_zip_bottom", "SELECT * FROM gold_outcomes_by_zip ORDER BY fail_pct ASC LIMIT 10")
run("outcomes_by_zip_all", "SELECT * FROM gold_outcomes_by_zip", 5)
run("outcome_mix_by_risk_type", f"""
    SELECT risk_level, inspection_type_group, COUNT(*) AS inspections,
           ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2) AS fail_pct
    FROM silver WHERE {OUTCOME} AND risk_level IN ('High','Medium','Low')
      AND inspection_type_group IN ('Canvass','Complaint','License','Re-inspection')
    GROUP BY 1, 2 ORDER BY 1, 2""")

# ------------------------------------------------- violations analysis
rep.h("Violations")
run("top_violations_current_code", """
    SELECT violation_number, violation_title, occurrences, inspections_cited,
           pct_in_failed_inspections
    FROM gold_top_violations WHERE code_version = '2018-07+'
    ORDER BY occurrences DESC LIMIT 15""")
run("top_violations_old_code", """
    SELECT violation_number, violation_title, occurrences, pct_in_failed_inspections
    FROM gold_top_violations WHERE code_version = 'pre-2018-07'
    ORDER BY occurrences DESC LIMIT 10""")
run("violations_most_linked_to_fail", """
    SELECT violation_number, violation_title, inspections_cited, pct_in_failed_inspections
    FROM gold_top_violations WHERE code_version = '2018-07+' AND inspections_cited >= 2000
    ORDER BY pct_in_failed_inspections DESC LIMIT 10""")
run("violation_count_vs_result", f"""
    SELECT CASE WHEN violation_count >= 10 THEN '10+' ELSE lpad(CAST(violation_count AS STRING), 2, '0') END AS violations,
           COUNT(*) AS inspections,
           ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2) AS fail_pct
    FROM silver WHERE {OUTCOME} AND code_version = '2018-07+' GROUP BY 1 ORDER BY 1""")
run("violation_pairs_in_failures", f"""
    WITH v AS (SELECT DISTINCT inspection_id, violation_number FROM silver_violations
               WHERE results = 'Fail' AND code_version = '2018-07+' AND violation_number IS NOT NULL)
    SELECT a.violation_number AS v1, b.violation_number AS v2, COUNT(*) AS failed_inspections
    FROM v a JOIN v b ON a.inspection_id = b.inspection_id AND a.violation_number < b.violation_number
    GROUP BY 1, 2 ORDER BY failed_inspections DESC LIMIT 10""")
run("fail_after_fail", f"""
    WITH ordered AS (
      SELECT license_no, inspection_dt, results,
             LAG(results) OVER (PARTITION BY license_no ORDER BY inspection_dt, inspection_id) AS prev_result
      FROM silver WHERE {OUTCOME} AND license_no > 0)
    SELECT prev_result, COUNT(*) AS inspections,
           ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)*100, 2) AS next_fail_pct
    FROM ordered WHERE prev_result IS NOT NULL GROUP BY prev_result ORDER BY prev_result""")

rep.write()
spark.stop()
