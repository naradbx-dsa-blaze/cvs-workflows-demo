# Databricks notebook source
# MAGIC %md
# MAGIC # Task — Run Summary
# MAGIC Final fan-in task. Collects **task values** from across the DAG and prints a digest.
# MAGIC Runs with `run_if: ALL_DONE` so it reports even when an upstream branch was skipped.

# COMMAND ----------
for n, d in [("catalog","users"),("schema","narasimha_kamathardi")]:
    dbutils.widgets.text(n, d)

rows   = dbutils.jobs.taskValues.get(taskKey="ingest", key="rows_appended", debugValue=0)
maxd   = dbutils.jobs.taskValues.get(taskKey="ingest", key="max_fill_date", debugValue="n/a")
dq     = dbutils.jobs.taskValues.get(taskKey="dq_gate", key="dq_status", debugValue="UNKNOWN")
abandon= dbutils.jobs.taskValues.get(taskKey="dq_gate", key="abandon_rate", debugValue=0.0)

print("="*46)
print("  CVS PHARMACY WORKFLOW — RUN SUMMARY")
print("="*46)
print(f"  rows appended ......... {rows:,}")
print(f"  max fill_date ......... {maxd}")
print(f"  data quality .......... {dq}")
print(f"  abandonment rate ...... {abandon:.1%}")
print("="*46)
