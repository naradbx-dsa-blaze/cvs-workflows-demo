# Databricks notebook source
# MAGIC %md
# MAGIC # Task 2 — Data Quality Gate
# MAGIC Reads the upstream **task value** `rows_appended`, runs quality checks, and publishes
# MAGIC a `dq_status` task value (`PASS`/`FAIL`) that drives a downstream **if/else condition task**.

# COMMAND ----------
from pyspark.sql import functions as F
for n, d in [("catalog","users"),("schema","narasimha_kamathardi")]:
    dbutils.widgets.text(n, d)
CATALOG = dbutils.widgets.get("catalog"); SCHEMA = dbutils.widgets.get("schema")
FQ = f"{CATALOG}.{SCHEMA}"

# Read task value published by the ingest task.
rows_appended = dbutils.jobs.taskValues.get(taskKey="ingest", key="rows_appended", debugValue=0)
max_fill_date = dbutils.jobs.taskValues.get(taskKey="ingest", key="max_fill_date", debugValue="n/a")
print(f"Upstream reported rows_appended={rows_appended}, max_fill_date={max_fill_date}")

# COMMAND ----------
checks = {}
df = spark.table(f"{FQ}.fact_prescriptions")

checks["rows_appended_gt_0"]      = rows_appended > 0
checks["no_null_rx_id"]           = df.filter(F.col("rx_id").isNull()).count() == 0
checks["revenue_non_negative"]    = df.filter(F.col("total_revenue") < 0).count() == 0
checks["status_in_domain"]        = df.filter(~F.col("status").isin("Filled","Abandoned","Transferred")).count() == 0
abandon_rate = df.filter(F.col("status")=="Abandoned").count() / max(df.count(),1)
checks["abandon_rate_under_50pct"] = abandon_rate < 0.50

for k, v in checks.items():
    print(f"  {'✅' if v else '❌'} {k}: {v}")
print(f"  ℹ️  overall abandonment rate = {abandon_rate:.1%}")

dq_status = "PASS" if all(checks.values()) else "FAIL"
print(f"\nDQ STATUS = {dq_status}")

# COMMAND ----------
# Publish for the condition task + summary.
dbutils.jobs.taskValues.set(key="dq_status", value=dq_status)
dbutils.jobs.taskValues.set(key="abandon_rate", value=round(abandon_rate, 4))
if dq_status == "FAIL":
    raise Exception(f"Data quality gate FAILED: {[k for k,v in checks.items() if not v]}")
