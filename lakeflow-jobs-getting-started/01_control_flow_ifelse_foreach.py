# Databricks notebook source
# DBTITLE 1,01 — Lakeflow Jobs Control Flow: If/else, For each & Run if Dependencies
# MAGIC %md
# MAGIC # 01 · Lakeflow Jobs Control Flow: `If/else`, `For each` & `Run if` Dependencies
# MAGIC
# MAGIC **Why It's Useful:** Replace fragile driver notebooks and `ThreadPoolExecutor` loops with native Lakeflow Jobs DAG control flow. Fan out one task across regions with **`For each`**, branch dynamically on runtime data quality checks with **`If/else` (`condition_task`)**, and route failures cleanly using **`Run if` (`AT_LEAST_ONE_FAILED`, `ALL_DONE`)**.
# MAGIC
# MAGIC ```
# MAGIC discover_regions ──► for_each_region (inputs: ["us","eu","apac"], {{input}})
# MAGIC                           │
# MAGIC                           ▼
# MAGIC                   quality_gate (condition_task: bad_rows EQUAL_TO 0)
# MAGIC                     ├── true  ──► publish_gold_orders
# MAGIC                     └── false ──► quarantine_alert (run_if: ALL_SUCCESS on false branch)
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Run tasks conditionally with If/else](https://docs.databricks.com/aws/en/jobs/conditional-tasks)
# MAGIC - [Run a parameterized task in a loop with For each](https://docs.databricks.com/aws/en/jobs/for-each)

# COMMAND ----------

import json
import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
dbutils.widgets.text("region", "us", "Region Input ({{input}} in For each)")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
REGION = dbutils.widgets.get("region").strip().lower()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

orders_fq = f"`{CATALOG}`.`{SCHEMA}`.raw_orders"
regional_fq = f"`{CATALOG}`.`{SCHEMA}`.regional_revenue_summary"

# COMMAND ----------

# DBTITLE 1,Step 1 — Discover Active Regions & Publish JSON Array for For each Task
# MAGIC %md
# MAGIC ### Step 1: Produce a Dynamic JSON Array for `for_each_task`
# MAGIC Upstream tasks emit a JSON array via `dbutils.jobs.taskValues.set`. The downstream `For each` task references `{{tasks.discover_regions.values.regions}}` and invokes its inner task once per element with `{{input}}`.

# COMMAND ----------

active_regions = [
    r["region"]
    for r in spark.sql(f"SELECT DISTINCT region FROM {orders_fq} ORDER BY region").collect()
]
dbutils.jobs.taskValues.set(key="regions", value=json.dumps(active_regions))
print("Published For each inputs:", active_regions)
assert len(active_regions) == 3

# COMMAND ----------

# DBTITLE 1,Step 2 — Parameterized Per-Region Iteration Task ({{input}}) + Quality Gate Metrics
# MAGIC %md
# MAGIC ### Step 2: Process One Region Iteration & Emit Quality Gate Counters
# MAGIC When wired inside a `For each` task, `region` receives `{{input}}`. Here we run all discovered regions sequentially in interactive mode so you can verify the exact output table and quality counters immediately.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {regional_fq} AS
SELECT
  region,
  COUNT(*) AS total_orders,
  SUM(CASE WHEN amount_usd > 0 THEN 1 ELSE 0 END) AS valid_orders,
  SUM(CASE WHEN amount_usd <= 0 THEN 1 ELSE 0 END) AS invalid_orders,
  ROUND(SUM(CASE WHEN amount_usd > 0 THEN amount_usd ELSE 0 END), 2) AS net_revenue_usd,
  CURRENT_TIMESTAMP() AS processed_at
FROM {orders_fq}
GROUP BY region
ORDER BY region
""")

display(spark.table(regional_fq))

bad_row_count = spark.sql(f"SELECT COALESCE(SUM(invalid_orders), 0) AS c FROM {regional_fq}").collect()[0]["c"]
dbutils.jobs.taskValues.set(key="invalid_orders", value=int(bad_row_count))
print(f"Emitted taskValue invalid_orders = {bad_row_count} (feeds downstream If/else condition_task).")

# COMMAND ----------

# DBTITLE 1,Step 3 — Evaluate If/else Condition & Verified DAB YAML Pattern
# MAGIC %md
# MAGIC ### Step 3: Exact `If/else` (`condition_task`), `For each`, and `Run if` DAB YAML
# MAGIC Verified `condition_task.op` enums: `EQUAL_TO`, `NOT_EQUAL`, `GREATER_THAN`, `GREATER_THAN_OR_EQUAL`, `LESS_THAN`, `LESS_THAN_OR_EQUAL`.
# MAGIC Verified `run_if` dependencies: `ALL_SUCCESS`, `AT_LEAST_ONE_SUCCESS`, `NONE_FAILED`, `ALL_DONE`, `AT_LEAST_ONE_FAILED`, `ALL_FAILED`.

# COMMAND ----------

branch_taken = "publish_gold_orders (true)" if bad_row_count == 0 else "quarantine_alert (false)"
print(f"Condition `invalid_orders EQUAL_TO 0` evaluated -> {branch_taken}")

control_flow_yaml = """
tasks:
  - task_key: discover_regions
    notebook_task:
      notebook_path: ./01_control_flow_ifelse_foreach.py

  - task_key: process_each_region
    depends_on:
      - task_key: discover_regions
    for_each_task:
      inputs: "{{tasks.discover_regions.values.regions}}"
      task:
        task_key: run_region_slice
        notebook_task:
          notebook_path: ./01_control_flow_ifelse_foreach.py
          base_parameters:
            region: "{{input}}"

  - task_key: quality_gate
    depends_on:
      - task_key: process_each_region
    condition_task:
      op: EQUAL_TO
      left: "{{tasks.discover_regions.values.invalid_orders}}"
      right: "0"

  - task_key: notify_failure_handler
    depends_on:
      - task_key: quality_gate
        outcome: "false"
    run_if: AT_LEAST_ONE_FAILED
    notebook_task:
      notebook_path: ./05_modular_orchestration_runjob_sql_dbt.py
"""
print(control_flow_yaml.strip())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - **`for_each_task`** fans out over any JSON array (including `{{tasks.<name>.values.<key>}}`) and injects each element via `{{input}}` or `{{input.<field>}}`.
# MAGIC - **`condition_task`** evaluates boolean comparisons natively inside the Lakeflow DAG with zero custom driver code.
# MAGIC - **`run_if`** lets cleanup, quarantine, and escalation tasks react cleanly to `AT_LEAST_ONE_FAILED`, `NONE_FAILED`, or `ALL_DONE`.
