# Databricks notebook source
# MAGIC %md
# MAGIC # Task 1 — Ingest / Incremental Append
# MAGIC Appends a fresh batch of recent prescriptions to `fact_prescriptions`.
# MAGIC
# MAGIC **Demonstrates:** job parameters (`catalog`, `schema`, `batch_size`, `run_date`)
# MAGIC and **task values** — publishes `rows_appended` + `max_fill_date` for downstream tasks.

# COMMAND ----------
from datetime import date, timedelta
from pyspark.sql import functions as F

for n, d in [("catalog", "users"), ("schema", "narasimha_kamathardi"),
             ("batch_size", "25000"), ("run_date", "")]:
    dbutils.widgets.text(n, d)

CATALOG = dbutils.widgets.get("catalog")
SCHEMA  = dbutils.widgets.get("schema")
BATCH   = int(dbutils.widgets.get("batch_size"))
FQ      = f"{CATALOG}.{SCHEMA}"
TODAY   = date(2026, 6, 11)   # demo "today" — aligns with the seeded history window
print(f"Ingest → {FQ}.fact_prescriptions  batch={BATCH}")

# COMMAND ----------
# Reuse the seeded star schema to mint realistic recent rows.
d = spark.table(f"{FQ}.dim_drug").select("drug_idx","drug_id","therapeutic_class","brand_generic","unit_price","recall_flag")
s = spark.table(f"{FQ}.dim_store").select("store_idx","store_id","region","state")
p = spark.table(f"{FQ}.dim_patient").select("patient_idx","patient_id","insurance_type")
N_DRUG, N_STORE, N_PT, N_PRESC = 800, 1200, 60000, 8000

offset = spark.table(f"{FQ}.fact_prescriptions").count()
base = spark.range(offset, offset + BATCH, numPartitions=8).select(
    F.col("id"),
    (F.abs(F.hash(F.col("id")*F.lit(2654435761)))%F.lit(N_DRUG)).alias("drug_idx"),
    (F.abs(F.hash(F.col("id")*F.lit(40503)))%F.lit(N_STORE)).alias("store_idx"),
    (F.abs(F.hash(F.col("id")*F.lit(2246822519)))%F.lit(N_PT)).alias("patient_idx"),
    (F.abs(F.hash(F.col("id")*F.lit(86028157)))%F.lit(N_PRESC)).alias("prescriber_idx"))
f = (base.join(d, "drug_idx").join(s, "store_idx").join(p, "patient_idx")
     .withColumn("fill_date", F.date_sub(F.lit(TODAY), (F.rand()*F.lit(2)).cast("int")))
     .withColumn("r", F.rand()))

status = F.when(F.col("r")<0.90,"Filled").when(F.col("r")<0.96,"Abandoned").otherwise("Transferred")
qd = F.rand()
COPAY_RATE = F.create_map(F.lit("Cash"),F.lit(1.0),F.lit("Commercial"),F.lit(0.20),
                          F.lit("Medicare"),F.lit(0.15),F.lit("Medicaid"),F.lit(0.05))
charge = F.col("quantity")*F.col("unit_price")
f = (f.withColumn("status", status)
       .withColumn("days_supply", F.when(qd<0.55,30).when(qd<0.85,90).otherwise(60))
       .withColumn("quantity", F.col("days_supply"))
       .withColumn("refill_number", F.floor(F.pow(F.rand(),F.lit(1.6))*F.lit(12)).cast("int"))
       .withColumn("channel", F.lit("Retail"))
       .withColumn("is_generic_substitution", (F.col("brand_generic")==F.lit("Generic")) & (F.rand()<0.7))
       .withColumn("total_charge", F.round(charge,2)))
filled = F.col("status")==F.lit("Filled")
copay = F.round(charge*F.element_at(COPAY_RATE, F.col("insurance_type")),2)
f = (f.withColumn("copay", F.when(filled, copay).otherwise(F.lit(0.0)))
       .withColumn("insurance_paid", F.when(filled, F.round(charge,2)-copay).otherwise(F.lit(0.0)))
       .withColumn("total_revenue", F.when(filled, F.round(charge,2)).otherwise(F.lit(0.0)))
       .withColumn("on_time_refill", F.when(filled, F.rand()<0.85).otherwise(F.lit(False)))
       .withColumn("rx_id", F.concat(F.lit("RX-"), F.lpad(F.col("id").cast("string"),10,"0")))
       .withColumn("prescriber_id", F.concat(F.lit("PR-"), F.lpad(F.col("prescriber_idx").cast("string"),6,"0"))))

out = f.select("rx_id","fill_date","store_id","drug_id","patient_id","prescriber_id",
               "quantity","days_supply","refill_number","channel","status",
               "is_generic_substitution","total_charge","copay","insurance_paid",
               "total_revenue","on_time_refill")
out.write.mode("append").saveAsTable(f"{FQ}.fact_prescriptions")

rows = out.count()
max_fill = str(spark.table(f"{FQ}.fact_prescriptions").agg(F.max("fill_date")).collect()[0][0])
print(f"Appended {rows} rows. New max fill_date = {max_fill}")

# COMMAND ----------
# Publish task values for downstream tasks (dq_gate, summary).
dbutils.jobs.taskValues.set(key="rows_appended", value=rows)
dbutils.jobs.taskValues.set(key="max_fill_date", value=max_fill)
print(f"Published task values: rows_appended={rows}, max_fill_date={max_fill}")
