# Databricks notebook source
# MAGIC %md
# MAGIC # Task — Alert on DQ Failure (condition-task FALSE branch)
# MAGIC Only runs when the `check_dq` **condition task** evaluates `dq_status == "PASS"` to **false**.
# MAGIC In a real demo this would page on-call / post to Slack via the webhook destination.

# COMMAND ----------
dq = dbutils.jobs.taskValues.get(taskKey="dq_gate", key="dq_status", debugValue="UNKNOWN")
print(f"⚠️  Data quality gate did not pass (dq_status={dq}). Raising alert + skipping publish.")
# Intentionally non-fatal: this branch handles the failure gracefully.
