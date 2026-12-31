# Databricks notebook source
# DBTITLE 1,03 — Job Parameters, dbutils.jobs.taskValues & Dynamic Value References
# MAGIC %md
# MAGIC # 03 · Job Parameters, `dbutils.jobs.taskValues` & Dynamic Value References
# MAGIC
# MAGIC **Why It's Useful:** Eliminate hardcoded dates, environment names, and scratch state tables between tasks. Pass job-level inputs via **`{{job.parameters.<name>}}`**, inject runtime metadata with **`{{job.id}}`**, **`{{job.run_id}}`**, and **`{{job.start_time.iso_date}}`**, and pass computed high-watermarks or row counts between tasks using **`dbutils.jobs.taskValues`** and **`{{tasks.<task_name>.values.<value_name>}}`**.
# MAGIC
# MAGIC ```
# MAGIC Job Parameters (run_date, min_order_usd) + {{job.run_id}}
# MAGIC        │
# MAGIC        ▼
# MAGIC Task A: compute_watermark ──► dbutils.jobs.taskValues.set("high_watermark_ts", ...)
# MAGIC        │
# MAGIC        ▼ ({{tasks.compute_watermark.values.high_watermark_ts}})
# MAGIC Task B: incremental_slice ──► dbutils.jobs.taskValues.get(taskKey=..., key=..., debugValue=...)
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Configure job parameters](https://docs.databricks.com/aws/en/jobs/parameters)
# MAGIC - [Share information between tasks using task values](https://docs.databricks.com/aws/en/jobs/task-values)
# MAGIC - [Dynamic value references](https://docs.databricks.com/aws/en/jobs/dynamic-value-references)

# COMMAND ----------

import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
dbutils.widgets.text("run_id", "interactive_dev_run", "Injected via {{job.run_id}}")
dbutils.widgets.text("run_date", "2026-12-05", "Injected via {{job.start_time.iso_date}}")
dbutils.widgets.text("min_order_usd", "250", "Job Parameter {{job.parameters.min_order_usd}}")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
RUN_ID = dbutils.widgets.get("run_id").strip()
RUN_DATE = dbutils.widgets.get("run_date").strip()
MIN_ORDER_USD = float(dbutils.widgets.get("min_order_usd").strip())

for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

orders_fq = f"`{CATALOG}`.`{SCHEMA}`.raw_orders"
audit_fq = f"`{CATALOG}`.`{SCHEMA}`.parameterized_run_audit"

# COMMAND ----------

# DBTITLE 1,Step 1 — Upstream Task: Compute High-Watermark & Emit Task Values
# MAGIC %md
# MAGIC ### Step 1: Publish Runtime Values via `dbutils.jobs.taskValues.set`
# MAGIC Compute the exact high-value order count and latest order timestamp for the requested threshold (`min_order_usd`) and publish them for any downstream task in the DAG.

# COMMAND ----------

stats = spark.sql(f"""
SELECT
  COUNT(*) AS matching_orders,
  ROUND(SUM(amount_usd), 2) AS matching_revenue_usd,
  CAST(MAX(order_ts) AS STRING) AS high_watermark_ts
FROM {orders_fq}
WHERE amount_usd >= {MIN_ORDER_USD}
""").collect()[0]

dbutils.jobs.taskValues.set(key="matching_orders", value=int(stats["matching_orders"]))
dbutils.jobs.taskValues.set(key="matching_revenue_usd", value=float(stats["matching_revenue_usd"]))
dbutils.jobs.taskValues.set(key="high_watermark_ts", value=str(stats["high_watermark_ts"]))

print(
    f"Published taskValues -> matching_orders={stats['matching_orders']}, "
    f"matching_revenue_usd={stats['matching_revenue_usd']}, "
    f"high_watermark_ts={stats['high_watermark_ts']}"
)

# COMMAND ----------

# DBTITLE 1,Step 2 — Downstream Task: Read Task Values Safely with debugValue (Not default)
# MAGIC %md
# MAGIC ### Step 2: Consume Upstream Values via `dbutils.jobs.taskValues.get(..., debugValue=...)`
# MAGIC **Best Practice (Official Docs):** Pass `debugValue` for interactive notebook runs instead of `default` so missing upstream keys fail loudly in production jobs rather than silently masking broken dependencies.

# COMMAND ----------

upstream_invalid = dbutils.jobs.taskValues.get(
    taskKey="control_flow_demo",
    key="invalid_orders",
    debugValue=0,
)
print(f"Read real upstream taskValue from control_flow_demo: invalid_orders = {upstream_invalid}")

upstream_count = int(stats["matching_orders"])
upstream_watermark = str(stats["high_watermark_ts"])

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {audit_fq} (
  job_run_id STRING,
  run_date STRING,
  min_order_usd DOUBLE,
  matching_orders BIGINT,
  high_watermark_ts STRING,
  recorded_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
INSERT INTO {audit_fq}
VALUES ('{RUN_ID}', '{RUN_DATE}', {MIN_ORDER_USD}, {int(upstream_count)}, '{upstream_watermark}', CURRENT_TIMESTAMP())
""")

display(spark.sql(f"SELECT * FROM {audit_fq} ORDER BY recorded_at DESC LIMIT 10"))
assert int(upstream_count) > 0

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dynamic Value References Cheat Sheet
# MAGIC | Reference | Resolved At Run Time |
# MAGIC |---|---|
# MAGIC | `{{job.id}}` | Unique Lakeflow Job ID |
# MAGIC | `{{job.run_id}}` | Unique Job Run ID (ideal for idempotency & lineage) |
# MAGIC | `{{job.start_time.iso_date}}` | UTC run start date (`YYYY-MM-DD`) |
# MAGIC | `{{job.parameters.<name>}}` | Job-level parameter (overridable per manual run) |
# MAGIC | `{{tasks.<task_name>.values.<value_name>}}` | Value emitted by an upstream task via `dbutils.jobs.taskValues.set` |
# MAGIC | `{{workspace.id}}` | Current Databricks workspace ID |
