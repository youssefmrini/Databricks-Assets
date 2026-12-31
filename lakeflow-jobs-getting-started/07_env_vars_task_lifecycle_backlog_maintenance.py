# Databricks notebook source
# DBTITLE 1,07 — Task Parameters, Serverless Env Vars, Clone/Disable Tasks, Backlog Thresholds & Maintenance Windows
# MAGIC %md
# MAGIC # 07 · Serverless Env Vars, Task Parameters, Task Lifecycle, Streaming Backlog Alerts & Maintenance Windows
# MAGIC
# MAGIC **Why It's Useful:** Complete your Lakeflow Jobs mastery with operational controls:
# MAGIC - **Serverless Environment Variables** (`os.environ`) for deployment-specific runtime config vs **Job/Task Parameters** (`dbutils.widgets`, CLI args)
# MAGIC - **Disable / Clone Tasks** to temporarily skip a task without losing its configuration or run history
# MAGIC - **Streaming Backlog Health Rules** (`STREAMING_BACKLOG_BYTES`) to alert on stalled Structured Streaming jobs
# MAGIC - **Continuous Job Maintenance Windows** (`day_of_week`, `start_hour`, `timezone_id`) to schedule platform upgrades during low-traffic hours
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Parameterize jobs](https://docs.databricks.com/aws/en/jobs/parameters)
# MAGIC - [Configure and edit tasks](https://docs.databricks.com/aws/en/jobs/configure-task)
# MAGIC - [Add notifications on a job](https://docs.databricks.com/aws/en/jobs/notifications)
# MAGIC - [Maintenance windows](https://docs.databricks.com/aws/en/ldp/maintenance-windows)

# COMMAND ----------

import os
import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
dbutils.widgets.text("deploy_env", "dev", "Task Parameter (deploy_env)")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
DEPLOY_ENV = dbutils.widgets.get("deploy_env").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Read optional serverless environment variable with safe fallback
app_tier = os.environ.get("LAKEFLOW_APP_TIER", "standard-demo")
print(f"Task parameter deploy_env={DEPLOY_ENV} | Serverless env var LAKEFLOW_APP_TIER={app_tier}")

# Simulate streaming backlog & maintenance-window SLA telemetry table
ops_rows = [
    ("orders_stream_job", "STREAMING_BACKLOG_BYTES", 104857600, 42100000, "OK", "SUNDAY 03:00 Europe/Paris"),
    ("clickstream_ingest_job", "STREAMING_BACKLOG_BYTES", 104857600, 158400000, "ALERT_THRESHOLD_EXCEEDED", "SUNDAY 04:00 Europe/Paris"),
    ("finance_gold_job", "RUN_DURATION_SECONDS", 1800, 620, "OK", "TUESDAY 02:00 America/New_York"),
]
ops_fq = f"`{CATALOG}`.`{SCHEMA}`.job_ops_health_checks"
spark.createDataFrame(
    ops_rows,
    ["job_name", "health_metric", "threshold_value", "observed_value", "health_status", "maintenance_window"],
).write.format("delta").mode("overwrite").saveAsTable(ops_fq)

display(spark.table(ops_fq))
assert spark.table(ops_fq).filter("health_status = 'ALERT_THRESHOLD_EXCEEDED'").count() == 1
print("Verified operational health-check & maintenance-window telemetry cleanly!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - Use **Serverless Environment Variables** for environment-scoped runtime config and **Job/Task Parameters** for dynamic run inputs (`{{job.parameters.*}}`).
# MAGIC - **Disable** a task in the Graph UI to skip it during incident mitigation while preserving its settings and run history; **Clone** any task to duplicate its upstream dependencies cleanly.
# MAGIC - Set a **Maintenance Window** (`day_of_week`, `start_hour`, `timezone_id`) on continuous jobs so platform upgrades land strictly inside off-peak hours.
