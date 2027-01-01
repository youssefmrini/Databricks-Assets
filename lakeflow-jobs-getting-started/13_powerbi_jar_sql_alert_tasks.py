# Databricks notebook source
# DBTITLE 1,13 — Power BI Refresh, Serverless JAR Tasks & SQL Alert-Driven Branching
# MAGIC %md
# MAGIC # 13 · Executive BI Refresh, Legacy JVM & Alert-Driven Branching: Power BI, Serverless JAR & SQL Alert Tasks
# MAGIC
# MAGIC **Why It's Useful:** Three task types cover the places a single job has to reach. A **Power BI** task refreshes the semantic model that executives read, a **serverless JAR** task runs legacy JVM code without a cluster, and a **SQL alert** task evaluates a business rule and returns its state so a downstream **`condition_task`** can branch. This notebook computes the regional KPI check that a SQL alert would run, and publishes the outcome as a task value that drives the branch.
# MAGIC
# MAGIC ```
# MAGIC raw_orders ──► regional KPI check (invalid rate, gross) ──► sql_alert_evaluations
# MAGIC                                                          │  taskValues: alert_state
# MAGIC                                                          ▼
# MAGIC                                           condition_task: alert_state == TRIGGERED
# MAGIC                                             ├─ TRUE  ──► Power BI refresh + JAR reconciliation
# MAGIC                                             └─ FALSE ──► Power BI refresh only
# MAGIC ```
# MAGIC
# MAGIC **Schema notes (checked against the bundle JSON schema of the CLI in use):**
# MAGIC - `power_bi_task` takes `connection_resource_name`, `power_bi_model` (`authentication_method`, `model_name`, `overwrite_existing`, `storage_mode`, `workspace_name`), `refresh_after_update`, `tables`, and `warehouse_id`. The schema has **no incremental refresh field**. Incremental refresh has to be configured in the semantic model, so verify it in the Power BI docs.
# MAGIC - Serverless JAR tasks use `spark_jar_task` with `environment_key`. The environment spec carries `java_dependencies`.
# MAGIC - `sql_task.alert` takes `alert_id` and `subscriptions`. The exact syntax that exposes the evaluation state to a downstream task needs confirming in the docs, so the branch below reads a **notebook task value** instead.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Configure and edit tasks](https://docs.databricks.com/aws/en/jobs/configure-task)
# MAGIC - [Conditional tasks (If/else)](https://docs.databricks.com/aws/en/jobs/conditional-tasks)
# MAGIC - [Task values](https://docs.databricks.com/aws/en/jobs/task-values)

# COMMAND ----------

import re
from datetime import datetime, timezone

from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}: {v}")

orders_fq = f"`{CATALOG}`.`{SCHEMA}`.raw_orders"
alerts_fq = f"`{CATALOG}`.`{SCHEMA}`.sql_alert_evaluations"

INVALID_RATE_LIMIT_PCT = 4.0      # alert when more than 4% of a region's orders are invalid
GROSS_FLOOR_RATIO = 0.5           # alert when a region's gross is below 50% of the all-region average per order

# COMMAND ----------

# DBTITLE 1,Step 1 — Regional KPI Anomaly Check over raw_orders
# MAGIC %md
# MAGIC ### Step 1: Compute Regional KPIs and Evaluate Alert Conditions
# MAGIC Two rules are evaluated per region: **invalid order rate** above the limit, and **gross per order** below half of the cross-region average. Each evaluation returns `TRIGGERED`, `OK`, or `ERROR`, the same states a SQL alert reports.

# COMMAND ----------

kpi_rows = spark.sql(f"""
SELECT
  region,
  COUNT(*) AS orders,
  ROUND(SUM(amount_usd), 2) AS gross_usd,
  SUM(CASE WHEN amount_usd <= 0 THEN 1 ELSE 0 END) AS invalid_orders
FROM {orders_fq}
GROUP BY region
ORDER BY region
""").collect()

total_orders = sum(r["orders"] for r in kpi_rows)
total_gross = sum(r["gross_usd"] for r in kpi_rows)
avg_gross_per_order = total_gross / total_orders if total_orders else 0.0

evaluations = []
for r in kpi_rows:
    invalid_pct = 100.0 * r["invalid_orders"] / r["orders"] if r["orders"] else 0.0
    gross_per_order = r["gross_usd"] / r["orders"] if r["orders"] else 0.0

    state_invalid = "TRIGGERED" if invalid_pct > INVALID_RATE_LIMIT_PCT else "OK"
    evaluations.append(("invalid_order_rate", r["region"], round(invalid_pct, 2), INVALID_RATE_LIMIT_PCT, "GREATER_THAN", state_invalid))

    floor = GROSS_FLOOR_RATIO * avg_gross_per_order
    state_gross = "TRIGGERED" if gross_per_order < floor else "OK"
    evaluations.append(("gross_per_order_floor", r["region"], round(gross_per_order, 2), round(floor, 2), "LESS_THAN", state_gross))

for e in evaluations:
    print(f"{e[0]:<24} region={e[1]:<5} observed={e[2]:>8}  threshold={e[3]:>8} {e[4]:<12} -> {e[5]}")

triggered = [e for e in evaluations if e[5] == "TRIGGERED"]
overall_state = "TRIGGERED" if triggered else "OK"
print(f"\nOverall alert state: {overall_state} ({len(triggered)} rule(s) triggered)")
assert any(e[5] == "TRIGGERED" for e in evaluations), "Demo data includes APAC invalid rows and should trigger the invalid-rate rule"

# COMMAND ----------

# DBTITLE 1,Step 2 — Publish the Alert State as a Task Value for If/else Branching
# MAGIC %md
# MAGIC ### Step 2: Publish `alert_state` for a Downstream `condition_task`
# MAGIC Downstream tasks read `{{tasks.powerbi_jar_alerts_demo.values.alert_state}}`. The branch compares that value to `TRIGGERED`.

# COMMAND ----------

dbutils.jobs.taskValues.set(key="alert_state", value=overall_state)
dbutils.jobs.taskValues.set(key="triggered_rules", value=len(triggered))
print(f"Task values published: alert_state={overall_state}, triggered_rules={len(triggered)}")

BRANCH_YAML = """\
- task_key: branch_on_alert
  depends_on:
    - task_key: powerbi_jar_alerts_demo
  condition_task:
    op: EQUAL_TO
    left: "{{tasks.powerbi_jar_alerts_demo.values.alert_state}}"
    right: TRIGGERED
"""
print(BRANCH_YAML)

# COMMAND ----------

# DBTITLE 1,Step 3 — Validated Task Templates: Power BI, Serverless JAR & SQL Alert
# MAGIC %md
# MAGIC ### Step 3: Reference Templates for the Three Task Types
# MAGIC Placeholders stand in for values that depend on your workspace (connection name, warehouse, Power BI workspace, alert ID, JAR location).

# COMMAND ----------

POWER_BI_TASK_YAML = """\
- task_key: exec_powerbi_refresh
  depends_on:
    - task_key: branch_on_alert
      outcome: "true"
  power_bi_task:
    connection_resource_name: REPLACE-WITH-CONNECTION-NAME
    power_bi_model:
      authentication_method: OAUTH
      model_name: orders_semantic_model
      overwrite_existing: true
      storage_mode: IMPORT
      workspace_name: REPLACE-WITH-POWERBI-WORKSPACE
    refresh_after_update: true
    tables:
      - catalog: youssef_demo
        schema: lakeflow_jobs_getting_started
        name: gold_orders_by_region
        storage_mode: IMPORT
    warehouse_id: REPLACE-WITH-WAREHOUSE-ID
"""

SERVERLESS_JAR_YAML = """\
environments:
  - environment_key: jar_reconcile_env
    spec:
      environment_version: "4"
      java_dependencies:
        - /Volumes/youssef_demo/lakeflow_jobs_getting_started/landing_orders/jars/orders-reconcile.jar
tasks:
  - task_key: legacy_jar_reconcile
    environment_key: jar_reconcile_env
    spark_jar_task:
      main_class_name: com.example.orders.Reconcile
      parameters:
        - "--run-date"
        - "{{job.start_time.iso_date}}"
"""

SQL_ALERT_TASK_YAML = """\
- task_key: regional_kpi_alert
  sql_task:
    warehouse_id: REPLACE-WITH-WAREHOUSE-ID
    alert:
      alert_id: REPLACE-WITH-ALERT-ID
      pause_subscriptions: false
      subscriptions:
        - user_name: REPLACE-WITH-USER-NAME
"""

for label, tpl in [("power_bi_task", POWER_BI_TASK_YAML), ("spark_jar_task (serverless)", SERVERLESS_JAR_YAML), ("sql_task (alert)", SQL_ALERT_TASK_YAML)]:
    print(f"--- {label} ---")
    print(tpl)

# COMMAND ----------

# DBTITLE 1,Step 4 — Write sql_alert_evaluations (Delta)
# MAGIC %md
# MAGIC ### Step 4: Persist Alert Evaluations for Audit

# COMMAND ----------

alert_schema = StructType([
    StructField("alert_rule", StringType(), False),
    StructField("region", StringType(), False),
    StructField("observed_value", DoubleType(), False),
    StructField("threshold_value", DoubleType(), False),
    StructField("comparison", StringType(), False),
    StructField("evaluation_state", StringType(), False),
    StructField("evaluated_at", StringType(), False),
])
evaluated_at = datetime.now(timezone.utc).isoformat()
spark.createDataFrame(
    [(e[0], e[1], float(e[2]), float(e[3]), e[4], e[5], evaluated_at) for e in evaluations],
    schema=alert_schema,
).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(alerts_fq)

display(spark.table(alerts_fq).groupBy("alert_rule", "evaluation_state").count())
assert spark.table(alerts_fq).count() == len(evaluations)
print(f"Wrote {len(evaluations)} alert evaluations to {alerts_fq}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - Use a **`power_bi_task`** to refresh the semantic model executives read, and set `refresh_after_update` so the dashboard reflects the latest load.
# MAGIC - Run legacy JVM code as a **serverless `spark_jar_task`** by declaring `java_dependencies` in an environment (environment version 4 or later), so no cluster has to be provisioned.
# MAGIC - Publish alert state as a **task value** and branch with **`condition_task`**. This works even where the SQL alert output syntax is still being confirmed.
# MAGIC - The bundle schema has **no incremental refresh** field on `power_bi_task`. Configure incremental refresh in the semantic model and verify it in the Power BI docs.
# MAGIC - Keep the alert rules in a table (`sql_alert_evaluations`) so every evaluation, including `OK` results, is auditable.
