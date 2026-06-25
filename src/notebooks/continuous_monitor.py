# Databricks notebook source
# MAGIC %md
# MAGIC # Continuous Task — Streaming Abandonment Monitor
# MAGIC Runs as a **continuous job** (always-on, auto-restart). Uses Structured Streaming over the
# MAGIC Delta change feed of `fact_prescriptions` to maintain a live abandonment rollup.

# COMMAND ----------
from pyspark.sql import functions as F
for n, d in [("catalog","users"),("schema","narasimha_kamathardi")]:
    dbutils.widgets.text(n, d)
CATALOG=dbutils.widgets.get("catalog"); SCHEMA=dbutils.widgets.get("schema")
FQ=f"{CATALOG}.{SCHEMA}"
CKPT=f"/Volumes/{CATALOG}/{SCHEMA}/workflow_landing/_ckpt_monitor"

# COMMAND ----------
# Stream new prescriptions as they land, aggregate live abandonment by region.
stream = (spark.readStream.format("delta")
          .option("maxFilesPerTrigger", 1)
          .table(f"{FQ}.fact_prescriptions"))

st = spark.table(f"{FQ}.dim_store").select("store_id","region")
agg = (stream.join(st, "store_id")
       .groupBy("region")
       .agg(F.count("*").alias("scripts"),
            (F.sum(F.when(F.col("status")=="Abandoned",1).otherwise(0))/F.count("*")).alias("abandon_rate")))

(agg.writeStream
   .format("delta")
   .outputMode("complete")
   .option("checkpointLocation", CKPT)
   .trigger(processingTime="30 seconds")
   .toTable(f"{FQ}.workflow_live_abandonment"))
