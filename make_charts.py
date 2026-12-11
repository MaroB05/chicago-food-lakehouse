"""Builds the report charts from the CSV results written by the Spark jobs.

    .venv\\Scripts\\python make_charts.py
"""
import json
from pathlib import Path

import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

R = Path(__file__).parent / "results"
OUT = R / "charts"
OUT.mkdir(parents=True, exist_ok=True)

BLUE, ORANGE, GREEN, GREY, RED = "#2a6f97", "#e07a1f", "#4c956c", "#8d99ae", "#c0392b"
plt.rcParams.update({"figure.dpi": 130, "axes.spines.top": False,
                     "axes.spines.right": False, "font.size": 9})


def save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT / f"{name}.png")
    plt.close(fig)
    print("wrote", OUT / f"{name}.png")


# 1. yearly pass / fail rate
y = pd.read_csv(R / "kpi_by_year.csv")
y = y[y.inspection_year <= 2026]
fig, ax = plt.subplots(figsize=(7, 3.4))
ax.plot(y.inspection_year, y.fail_rate_pct, marker="o", color=RED, label="Fail")
ax.plot(y.inspection_year, y.cond_pct, marker="o", color=ORANGE, label="Pass w/ Conditions")
ax.plot(y.inspection_year, y.pass_rate_pct - y.cond_pct, marker="o", color=GREEN, label="Pass")
ax.axvline(2018.5, color=GREY, ls="--", lw=1)
ax.text(2018.6, ax.get_ylim()[1] * 0.95, "new food code\n(Jul 2018)", fontsize=7, color=GREY, va="top")
ax.set_ylabel("% of inspections")
ax.set_title("Inspection outcomes by year")
ax.legend(frameon=False, ncol=3, loc="upper left", bbox_to_anchor=(0, -0.12))
save(fig, "outcomes_by_year")

# 2. fail rate by risk level
r = pd.read_csv(R / "kpi_fail_rate_by_risk.csv")
r = r[r.risk_level.isin(["High", "Medium", "Low"])]
fig, ax = plt.subplots(figsize=(5, 3))
ax.bar(r.risk_level, r.fail_pct, color=RED, label="Fail")
ax.bar(r.risk_level, r.cond_pct, bottom=r.fail_pct, color=ORANGE, label="Pass w/ Conditions")
for i, v in enumerate(r.fail_pct):
    ax.text(i, v / 2, f"{v:.1f}%", ha="center", color="white", fontsize=8)
ax.set_ylabel("% of inspections")
ax.set_title("Fail / conditional rate by risk level")
ax.legend(frameon=False, fontsize=7)
save(fig, "fail_by_risk")

# 3. facility types
f = pd.read_csv(R / "outcomes_by_facility_type.csv").sort_values("fail_pct").tail(12)
fig, ax = plt.subplots(figsize=(6, 3.8))
ax.barh(f.facility_type, f.fail_pct, color=BLUE)
for i, (v, n) in enumerate(zip(f.fail_pct, f.inspections)):
    ax.text(v + 0.3, i, f"{v:.1f}%  (n={n:,})", va="center", fontsize=7)
ax.set_xlabel("fail rate %")
ax.set_title("Fail rate by facility type (>= 1,000 inspections)")
save(fig, "fail_by_facility_type")

# 4. top violations (current code)
v = pd.read_csv(R / "top_violations_current_code.csv").head(10).iloc[::-1]
labels = [f"{n}. {str(t)[:45]}" for n, t in zip(v.violation_number, v.violation_title)]
fig, ax = plt.subplots(figsize=(7, 3.8))
ax.barh(labels, v.occurrences, color=BLUE)
ax.set_xlabel("citations (since July 2018)")
ax.set_title("Most cited violations")
save(fig, "top_violations")

# 5. violations count vs fail rate
vc = pd.read_csv(R / "violation_count_vs_result.csv")
fig, ax = plt.subplots(figsize=(6, 3))
ax.bar(vc.violations.astype(str), vc.fail_pct, color=RED)
ax.set_xlabel("violations cited in the inspection")
ax.set_ylabel("fail rate %")
ax.set_title("More violations, more failures (since July 2018)")
save(fig, "violations_vs_fail")

# 6. zip map-like scatter
z = pd.read_csv(R / "outcomes_by_zip_all.csv").dropna(subset=["lat", "lon"])
fig, ax = plt.subplots(figsize=(4.4, 5.2))
sc = ax.scatter(z.lon, z.lat, s=z.inspections / 60, c=z.fail_pct, cmap="RdYlGn_r", alpha=.85,
                edgecolor="k", linewidth=.3)
for _, row in z.nlargest(4, "fail_pct").iterrows():
    ax.annotate(str(int(row["zip"])), (row.lon, row.lat), fontsize=6, xytext=(3, 3), textcoords="offset points")
fig.colorbar(sc, ax=ax, label="fail rate %", shrink=.7)
ax.set_title("Fail rate by ZIP (size = inspections)")
ax.set_xticks([]); ax.set_yticks([])
save(fig, "fail_by_zip")

# 7. CSV vs Parquet timings + storage
d1 = json.loads((R / "01_csv_to_parquet.json").read_text())
qt = d1["query_timings"]
names = list(qt)
fig, axes = plt.subplots(1, 2, figsize=(8, 3))
x = range(len(names))
axes[0].bar([i - .2 for i in x], [qt[n]["csv"]["median_s"] for n in names], .4, label="CSV", color=GREY)
axes[0].bar([i + .2 for i in x], [qt[n]["parquet"]["median_s"] for n in names], .4, label="Parquet", color=BLUE)
axes[0].set_xticks(list(x), [n.split()[0] for n in names])
axes[0].set_ylabel("median seconds")
axes[0].set_title("Query time")
axes[0].legend(frameon=False)
codecs = {k: v for k, v in d1["codecs"].items() if "bytes" in v}
sizes = {"CSV": d1["storage_bytes"]["csv"], **{f"pq {k}": v["bytes"] for k, v in codecs.items()}}
axes[1].bar(list(sizes), [s / 2**20 for s in sizes.values()], color=[GREY] + [BLUE] * len(codecs))
axes[1].set_ylabel("MiB")
axes[1].set_title("Storage size")
axes[1].tick_params(axis="x", rotation=30)
save(fig, "csv_vs_parquet")

# 8. optimisation before / after
d6 = json.loads((R / "06_optimization.json").read_text())["results"]
pairs = [("Partition pruning\n(vs flat, no pushdown)", d6["partition_pruning"]["flat_nopushdown_s"],
          d6["partition_pruning"]["partitioned_parquet_s"]),
         ("Caching (4 queries)", d6["caching"]["no_cache_s"], d6["caching"]["cached_s"]),
         ("Broadcast join", d6["broadcast_join"]["sort_merge_s"], d6["broadcast_join"]["broadcast_s"]),
         ("8 vs 200 shuffle parts", d6["shuffle_partitions"]["p200_s"], d6["shuffle_partitions"]["p8_s"])]
fig, ax = plt.subplots(figsize=(7, 3))
x = range(len(pairs))
ax.bar([i - .2 for i in x], [p[1] for p in pairs], .4, color=GREY, label="before")
ax.bar([i + .2 for i in x], [p[2] for p in pairs], .4, color=GREEN, label="after")
ax.set_xticks(list(x), [p[0] for p in pairs])
ax.set_ylabel("median seconds")
ax.set_title("Optimisation: before vs after")
ax.legend(frameon=False)
save(fig, "optimizations")
