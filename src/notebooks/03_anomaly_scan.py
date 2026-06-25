# Databricks notebook source
# MAGIC %md
# MAGIC # Task 3 — Per-Region Anomaly Scan (for_each iteration body)
# MAGIC Invoked once per region by a **for_each task**. The `{{input}}` of the loop is passed
# MAGIC as the `region` parameter. Writes any spikes to `anomaly_alerts`.

# COMMAND ----------
from pyspark.sql import functions as F
for n, d in [("catalog","users"),("schema","narasimha_kamathardi"),
             ("region","Southeast"),("threshold","0.15")]:
    dbutils.widgets.text(n, d)
CATALOG=dbutils.widgets.get("catalog"); SCHEMA=dbutils.widgets.get("schema")
REGION=dbutils.widgets.get("region"); THRESHOLD=float(dbutils.widgets.get("threshold"))
FQ=f"{CATALOG}.{SCHEMA}"
print(f"Scanning region={REGION} for abandonment > {THRESHOLD:.0%}")

# COMMAND ----------
rx = spark.table(f"{FQ}.fact_prescriptions")
st = spark.table(f"{FQ}.dim_store").select("store_id","region")
joined = rx.join(st, "store_id").filter(F.col("region")==REGION)

agg = (joined.groupBy(F.date_trunc("month", F.col("fill_date")).alias("month"))
       .agg((F.sum(F.when(F.col("status")=="Abandoned",1).otherwise(0))/F.count("*")).alias("abandon_rate"),
            F.count("*").alias("scripts"))
       .filter(F.col("abandon_rate") > THRESHOLD)
       .withColumn("region", F.lit(REGION))
       .withColumn("detected_at", F.current_timestamp())
       .withColumn("severity", F.when(F.col("abandon_rate")>0.30,"HIGH")
                                .when(F.col("abandon_rate")>0.20,"MEDIUM").otherwise("LOW")))

n_alerts = agg.count()
print(f"Region {REGION}: {n_alerts} month(s) breaching threshold")
if n_alerts:
    agg.select("region","month","abandon_rate","scripts","severity","detected_at").show(truncate=False)
    (agg.select("region","month","abandon_rate","scripts","severity","detected_at")
        .write.mode("append").option("mergeSchema","true").saveAsTable(f"{FQ}.workflow_anomaly_alerts"))

dbutils.jobs.taskValues.set(key=f"alerts_{REGION}", value=n_alerts)
