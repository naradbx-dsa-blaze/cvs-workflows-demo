# Databricks notebook source
# MAGIC %md
# MAGIC # Event-Driven Task — Process Files on Arrival
# MAGIC Triggered by a **file-arrival trigger** watching the UC volume
# MAGIC `/Volumes/users/narasimha_kamathardi/workflow_landing/`.
# MAGIC Drop any CSV/JSON there to fire the job.

# COMMAND ----------
for n, d in [("catalog","users"),("schema","narasimha_kamathardi"),
             ("landing_path","/Volumes/users/narasimha_kamathardi/workflow_landing")]:
    dbutils.widgets.text(n, d)
LANDING = dbutils.widgets.get("landing_path")

# COMMAND ----------
files = dbutils.fs.ls(LANDING)
print(f"Found {len(files)} object(s) in {LANDING}:")
for f in files:
    print(f"  • {f.name}  ({f.size} bytes)")

# In a real pipeline you'd read + validate + merge these into a bronze table here.
# The point of this task is to show the trigger firing on file arrival.
dbutils.jobs.taskValues.set(key="files_seen", value=len(files))
print("Event-driven run complete.")
