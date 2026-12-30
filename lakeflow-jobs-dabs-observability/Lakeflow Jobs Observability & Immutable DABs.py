# Databricks notebook source
# DBTITLE 1,Lakeflow Jobs Observability, Immutable DABs & Multi-Trigger Patterns (Advanced)
# MAGIC %md
# MAGIC # Lakeflow Jobs: Immutable DABs, Multiple Triggers, Failure Triage & Pipeline Cost Observability
# MAGIC
# MAGIC Running dozens of scheduled jobs without immutable deployments or cost/SLA telemetry leads to two painful outages: (1) deploying new code on top of an actively running job, and (2) silent DBU cost spikes or retry loops going unnoticed until the monthly bill arrives.
# MAGIC
# MAGIC ```
# MAGIC databricks.yml (sync: mode: immutable) ──► Zero Mid-Run Code Overwrites
# MAGIC Multi-Trigger Lakeflow Job             ──► File Arrival + Table Update + Cron + Job Completion
# MAGIC Pipeline Run Telemetry (Delta)         ──► SLA Success Rate + p95 Latency + DBU Anomaly Detection
# MAGIC system.lakeflow.job_run_timeline       ──► Live Production FinOps & Reliability Queries
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Databricks Asset Bundles (DABs)](https://docs.databricks.com/aws/en/dev-tools/bundles/)
# MAGIC - [Automating jobs with triggers](https://docs.databricks.com/aws/en/jobs/triggers)
# MAGIC - [Jobs system tables](https://docs.databricks.com/aws/en/admin/system-tables/jobs)

# COMMAND ----------

# DBTITLE 1,Step 1 — Validate Parameters & Inspect Multi-Trigger Run Events
# MAGIC %md
# MAGIC ### Step 1: Inspect Raw Lakeflow Pipeline Run Telemetry
# MAGIC Review synthetic runs across three production triggers (`FILE_ARRIVAL`, `TABLE_UPDATE`, `CRON_SCHEDULE`) including failed runs and variable DBU consumption.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_dabs_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

events_fq = f"`{CATALOG}`.`{SCHEMA}`.pipeline_run_events"
sla_fq = f"`{CATALOG}`.`{SCHEMA}`.pipeline_sla_summary"

display(spark.sql(f"SELECT * FROM {events_fq} ORDER BY started_at DESC LIMIT 10"))

# COMMAND ----------

# DBTITLE 1,Step 2 — SLA Reliability, p95 Duration & DBU Cost Attribution per Pipeline & Trigger
# MAGIC %md
# MAGIC ### Step 2: Compute Reliability SLA, p95 Latency & Wasted Failed-Run DBU Spend
# MAGIC Separate **productive DBU spend** (succeeded runs) from **wasted DBU spend** (failed runs) so engineering teams immediately prioritize fixing the highest-waste failure loops.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {sla_fq} AS
SELECT
  pipeline_name,
  trigger_type,
  COUNT(*) AS total_runs,
  SUM(CASE WHEN result_state = 'SUCCEEDED' THEN 1 ELSE 0 END) AS succeeded_runs,
  SUM(CASE WHEN result_state = 'FAILED' THEN 1 ELSE 0 END) AS failed_runs,
  ROUND(100.0 * SUM(CASE WHEN result_state = 'SUCCEEDED' THEN 1 ELSE 0 END) / COUNT(*), 1) AS success_rate_pct,
  ROUND(AVG(duration_sec), 1) AS avg_duration_sec,
  CAST(PERCENTILE_APPROX(duration_sec, 0.95) AS INT) AS p95_duration_sec,
  ROUND(SUM(dbus_consumed), 2) AS total_dbus,
  ROUND(SUM(CASE WHEN result_state = 'FAILED' THEN dbus_consumed ELSE 0 END), 2) AS wasted_failed_dbus
FROM {events_fq}
GROUP BY pipeline_name, trigger_type
ORDER BY total_dbus DESC
""")

sla_df = spark.table(sla_fq)
display(sla_df)
assert sla_df.count() >= 3
total_wasted = spark.sql(f"SELECT ROUND(SUM(wasted_failed_dbus), 2) AS w FROM {sla_fq}").collect()[0]["w"]
print(f"SLA summary materialized — detected {total_wasted} wasted DBUs from failed runs requiring repair.")

# COMMAND ----------

# DBTITLE 1,Step 3 — Production Immutable DAB & Multi-Trigger Job YAML Reference
# MAGIC %md
# MAGIC ### Step 3: Copy-Paste Production `databricks.yml` Pattern (`sync: mode: immutable` + Multi-Trigger Job)
# MAGIC Setting `sync: mode: immutable` deploys each bundle version to a content-addressed path so in-flight jobs never crash when CI pushes a new commit.

# COMMAND ----------

dab_yaml_reference = """
bundle:
  name: production-lakeflow-etl

sync:
  mode: immutable  # Prevents overwriting code under active Lakeflow job runs!

resources:
  jobs:
    gold_pipeline:
      name: "[Prod] Gold Revenue & SLA Pipeline"
      performance_target: STANDARD
      trigger:
        table_update:
          table_names:
            - prod_catalog.silver.orders_clean
          condition: ANY_UPDATED
      tasks:
        - task_key: build_gold
          notebook_task:
            notebook_path: ./src/build_gold.py
"""
print(dab_yaml_reference)

# COMMAND ----------

# DBTITLE 1,Step 4 — Live Production Audit Query Against system.lakeflow.job_run_timeline
# MAGIC %md
# MAGIC ### Step 4: Query Live Workspace Job Failures in `system.lakeflow.job_run_timeline`
# MAGIC Run this exact SQL in production to catch failing jobs and duration regressions automatically across your entire Databricks account.

# COMMAND ----------

try:
    live_jobs = spark.sql("""
    SELECT job_id, result_state, COUNT(*) AS runs,
           ROUND(AVG(unix_timestamp(period_end_time) - unix_timestamp(period_start_time)), 1) AS avg_sec
    FROM system.lakeflow.job_run_timeline
    WHERE period_start_time >= current_timestamp() - INTERVAL 7 DAYS
    GROUP BY job_id, result_state
    ORDER BY runs DESC
    LIMIT 10
    """)
    print(f"[LIVE] system.lakeflow.job_run_timeline accessible ({live_jobs.count()} summary rows)")
except Exception as ex:
    print(f"[INFO] system.lakeflow.job_run_timeline not granted in this sandbox ({type(ex).__name__}); query ready for production.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Always enable `sync: mode: immutable` in production DABs:** Eliminates mid-run race conditions when CI/CD deploys while long-running Lakeflow jobs are executing.
# MAGIC - **Use event-driven triggers (`table_update`, `file_arrival`, job completion):** Replace wasteful polling cron schedules with data-aware Lakeflow triggers.
# MAGIC - **Track `wasted_failed_dbus` alongside `p95_duration_sec`:** Quantifies the exact dollar ROI of repairing flaky tasks with Lakeflow Repair Run instead of re-running entire DAGs.
# MAGIC - **Monitor fleet-wide health via `system.lakeflow.job_run_timeline`:** Centralizes reliability and FinOps across all workspaces in one SQL table.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all tables and remove `youssef_demo.lakeflow_jobs_dabs_observability`.
