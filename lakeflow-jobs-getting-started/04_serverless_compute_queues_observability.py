# Databricks notebook source
# DBTITLE 1,04 — Serverless Compute, Retries, Timeouts, Queueing, Repair Runs & System Tables
# MAGIC %md
# MAGIC # 04 · Serverless Compute, Retries, Queueing, Repair Runs & `system.lakeflow.*`
# MAGIC
# MAGIC **Why It's Useful:** Serverless compute removes cluster sizing and warm-up toil (`performance_target: PERFORMANCE_OPTIMIZED | STANDARD` + isolated `environments`), **Queueing (`queue.enabled: true`)** holds burst runs instead of dropping them, **Repair runs** re-execute only failed tasks without redoing succeeded stages, and **`system.lakeflow.job_run_timeline`** gives instant SQL visibility into queue wait, setup overhead, and failed-run DBU waste.
# MAGIC
# MAGIC ```
# MAGIC Serverless Environment (v5 + pip deps) ──► Fast Cold Start + Auto-Optimized Retries
# MAGIC Queueing (queue.enabled: true)         ──► Buffers Burst Triggers Instead of Skipping
# MAGIC Repair Run (2+ Task DAGs)              ──► Re-Runs Only Unsuccessful Tasks From Start
# MAGIC system.lakeflow.job_run_timeline       ──► SQL SLA, Queue Latency & FinOps Attribution
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Configure compute for jobs](https://docs.databricks.com/aws/en/jobs/compute)
# MAGIC - [Repair failed job runs](https://docs.databricks.com/aws/en/jobs/repair-job-failures)
# MAGIC - [Monitor Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/monitor)
# MAGIC - [Jobs system tables reference](https://docs.databricks.com/aws/en/admin/system-tables/jobs)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

tel_fq = f"`{CATALOG}`.`{SCHEMA}`.demo_job_run_timeline"
sla_fq = f"`{CATALOG}`.`{SCHEMA}`.serverless_job_sla_metrics"

# COMMAND ----------

# DBTITLE 1,Step 1 — Compute Queue Wait, Setup Overhead, p95 Execution & Wasted Failed-Run DBUs
# MAGIC %md
# MAGIC ### Step 1: Analyze Job Reliability & Queue Overhead (Mirrors `system.lakeflow.job_run_timeline`)
# MAGIC Uses the exact column names of `system.lakeflow.job_run_timeline` (`period_start_time`, `result_state`, `setup_duration_seconds`, `queue_duration_seconds`, `execution_duration_seconds`) so the same query works directly on your production system tables.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {sla_fq} AS
SELECT
  run_name,
  trigger_type,
  COUNT(*) AS total_runs,
  SUM(CASE WHEN result_state = 'SUCCEEDED' THEN 1 ELSE 0 END) AS succeeded_runs,
  SUM(CASE WHEN result_state IN ('FAILED', 'TIMEDOUT') THEN 1 ELSE 0 END) AS failed_or_timeout_runs,
  ROUND(100.0 * SUM(CASE WHEN result_state = 'SUCCEEDED' THEN 1 ELSE 0 END) / COUNT(*), 1) AS success_rate_pct,
  ROUND(AVG(setup_duration_seconds), 1) AS avg_setup_sec,
  ROUND(AVG(queue_duration_seconds), 1) AS avg_queue_sec,
  CAST(PERCENTILE_APPROX(execution_duration_seconds, 0.95) AS INT) AS p95_exec_sec,
  ROUND(SUM(dbus_consumed), 2) AS total_dbus,
  ROUND(SUM(CASE WHEN result_state IN ('FAILED', 'TIMEDOUT') THEN dbus_consumed ELSE 0 END), 2) AS wasted_dbus
FROM {tel_fq}
GROUP BY run_name, trigger_type
ORDER BY wasted_dbus DESC
""")

df_sla = spark.table(sla_fq)
display(df_sla)
assert df_sla.count() >= 3

# COMMAND ----------

# DBTITLE 1,Step 2 — Production Query on Live system.lakeflow.job_run_timeline (When Enabled)
# MAGIC %md
# MAGIC ### Step 2: Query Live `system.lakeflow.job_run_timeline` & `system.lakeflow.job_task_run_timeline`
# MAGIC Runs safely when your workspace has `system.lakeflow` access granted (and prints a clean hint otherwise).

# COMMAND ----------

try:
    live_df = spark.sql("""
        SELECT
          j.name AS job_name,
          r.trigger_type,
          r.result_state,
          COUNT(*) AS runs,
          ROUND(AVG(r.queue_duration_seconds), 1) AS avg_queue_sec,
          ROUND(AVG(r.execution_duration_seconds), 1) AS avg_exec_sec
        FROM system.lakeflow.job_run_timeline r
        LEFT JOIN system.lakeflow.jobs j
          ON r.workspace_id = j.workspace_id AND r.job_id = j.job_id
        WHERE r.period_start_time >= CURRENT_TIMESTAMP() - INTERVAL 7 DAYS
        GROUP BY j.name, r.trigger_type, r.result_state
        ORDER BY runs DESC
        LIMIT 10
    """)
    display(live_df)
    print("Successfully queried live system.lakeflow.job_run_timeline!")
except Exception as exc:
    print(f"Live system.lakeflow query skipped (grant SELECT on system.lakeflow to enable): {str(exc)[:180]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Serverless Compute, Retries, Timeout & Queue YAML Reference
# MAGIC ```yaml
# MAGIC resources:
# MAGIC   jobs:
# MAGIC     serverless_orders_job:
# MAGIC       name: serverless_orders_job
# MAGIC       performance_target: PERFORMANCE_OPTIMIZED
# MAGIC       max_concurrent_runs: 2
# MAGIC       queue:
# MAGIC         enabled: true
# MAGIC       environments:
# MAGIC         - environment_key: py_env
# MAGIC           spec:
# MAGIC             environment_version: "5"
# MAGIC             dependencies:
# MAGIC               - pydantic>=2.0
# MAGIC       tasks:
# MAGIC         - task_key: ingest_orders
# MAGIC           environment_key: py_env
# MAGIC           max_retries: 2
# MAGIC           min_retry_interval_millis: 2000
# MAGIC           retry_on_timeout: false
# MAGIC           timeout_seconds: 1800
# MAGIC           notebook_task:
# MAGIC             notebook_path: ./02_event_triggers_file_table_continuous.py
# MAGIC ```
# MAGIC
# MAGIC ### Key Takeaways
# MAGIC - Use **`performance_target: PERFORMANCE_OPTIMIZED`** for latency-sensitive jobs or **`STANDARD`** for steady-state cost efficiency.
# MAGIC - Enable **`queue.enabled: true`** so burst triggers queue cleanly instead of skipping runs when `max_concurrent_runs` is reached.
# MAGIC - Use **Repair runs** on multi-task jobs to re-run only failed tasks from the beginning without recomputing succeeded upstream stages.
