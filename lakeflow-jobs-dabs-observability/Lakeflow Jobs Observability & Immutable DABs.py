# Databricks notebook source
# DBTITLE 1,Lakeflow Jobs Observability, Multiple Triggers & Immutable DABs
# MAGIC %md
# MAGIC # Lakeflow Jobs: Immutable DABs, Multiple Triggers & Pipeline Cost Observability
# MAGIC Covers production Lakeflow Jobs orchestration best practices:
# MAGIC 1. **Immutable DAB Deployments (`sync: mode: immutable`)** — prevents overwriting code underneath active runs.
# MAGIC 2. **Multiple Triggers & Job Completion Triggers** — combine File Arrival, Table Update, and Cron triggers cleanly.
# MAGIC 3. **Pipeline Events & Cost System Tables** — track run duration, failure rate, and DBU spend per pipeline.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Databricks Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
# MAGIC - [Lakeflow Jobs triggers](https://docs.databricks.com/aws/en/jobs/triggers)
# MAGIC - [Jobs system tables](https://docs.databricks.com/aws/en/admin/system-tables/jobs)

# COMMAND ----------

import re
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_dabs_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# COMMAND ----------

# DBTITLE 1,1. Compute SLA Reliability & DBU Cost Summary per Pipeline & Trigger Type
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.pipeline_sla_summary AS
SELECT
  pipeline_name,
  trigger_type,
  COUNT(*) AS total_runs,
  SUM(CASE WHEN result_state = 'SUCCEEDED' THEN 1 ELSE 0 END) AS succeeded_runs,
  ROUND(100.0 * SUM(CASE WHEN result_state = 'SUCCEEDED' THEN 1 ELSE 0 END) / COUNT(*), 1) AS success_rate_pct,
  ROUND(AVG(duration_sec), 1) AS avg_duration_sec,
  ROUND(SUM(dbus_consumed), 2) AS total_dbus
FROM `{CATALOG}`.`{SCHEMA}`.pipeline_run_events
GROUP BY pipeline_name, trigger_type
ORDER BY total_dbus DESC
""")
out = spark.table(f"`{CATALOG}`.`{SCHEMA}`.pipeline_sla_summary")
display(out)
assert out.count() >= 3
print("Verified Lakeflow Jobs SLA & cost summary. Run 99_cleanup.py when done.")
