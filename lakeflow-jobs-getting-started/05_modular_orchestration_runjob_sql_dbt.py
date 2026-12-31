# Databricks notebook source
# DBTITLE 1,05 — Modular Orchestration: Run Job, SQL, Pipeline, dbt, Python Wheel, Git & Webhooks
# MAGIC %md
# MAGIC # 05 · Modular Orchestration: `Run Job`, SQL, Pipeline, `dbt`, Python Wheel, Git & Webhooks
# MAGIC
# MAGIC **Why It's Useful:** One Lakeflow Job can coordinate your entire data & AI stack — **Lakeflow Pipelines (`pipeline_task`)**, **SQL queries & alerts (`sql_task`)**, **dbt transformations (`dbt_task`)**, **Python wheels & scripts (`python_wheel_task`, `spark_python_task`)**, **AI/BI Dashboards (`dashboard_task`)**, and **reusable sub-jobs (`run_job_task`)** — all pulled automatically from **Git (`git_source`)** with targeted Slack/PagerDuty **webhooks (`webhook_notifications`)**.
# MAGIC
# MAGIC ```
# MAGIC pipeline_task (LDP Silver) ──► dbt_task (Gold Models) ──► sql_task (Quality Check)
# MAGIC                                                                 │
# MAGIC                                                                 ├──► dashboard_task (Refresh BI)
# MAGIC                                                                 └──► run_job_task (Reusable Alert Sub-Job)
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Configure and edit tasks in Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/configure-task)
# MAGIC - [Use Git with Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/git)
# MAGIC - [Add notifications on a job](https://docs.databricks.com/aws/en/jobs/notifications)
# MAGIC - [Declarative Automation Bundles Job Task Types](https://docs.databricks.com/aws/en/dev-tools/bundles/job-task-types)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

orders_fq = f"`{CATALOG}`.`{SCHEMA}`.raw_orders"
mart_fq = f"`{CATALOG}`.`{SCHEMA}`.gold_executive_mart"
alert_fq = f"`{CATALOG}`.`{SCHEMA}`.sql_quality_alerts"

# COMMAND ----------

# DBTITLE 1,Step 1 — Build Gold Executive Mart (Downstream of Pipeline & dbt Tasks)
# MAGIC %md
# MAGIC ### Step 1: Materialize the Gold Executive Revenue Mart
# MAGIC Aggregates clean paid orders by region and product SKU — ready for an AI/BI Dashboard refresh (`dashboard_task`) and SQL Alert evaluation (`sql_task`).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {mart_fq} AS
SELECT
  region,
  sku,
  product_name,
  COUNT(*) AS paid_orders,
  SUM(quantity) AS total_units,
  ROUND(SUM(amount_usd), 2) AS gross_revenue_usd,
  ROUND(AVG(amount_usd), 2) AS avg_order_value_usd
FROM {orders_fq}
WHERE order_status = 'PAID' AND amount_usd > 0
GROUP BY region, sku, product_name
ORDER BY gross_revenue_usd DESC
""")

display(spark.table(mart_fq))
assert spark.table(mart_fq).count() >= 6

# COMMAND ----------

# DBTITLE 1,Step 2 — SQL Quality Alert Evaluation (Feeds Webhook & Email Notifications)
# MAGIC %md
# MAGIC ### Step 2: Evaluate Automated SQL Quality Rules
# MAGIC Flags any region with invalid rows so a downstream `webhook_notifications` (`on_failure` / `on_duration_warning_threshold_exceeded`) or `run_job_task` escalation workflow fires immediately with zero noisy alerts (`alert_on_last_attempt: true`).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {alert_fq} AS
SELECT
  region,
  COUNT(*) AS invalid_row_count,
  CASE WHEN COUNT(*) > 0 THEN 'ALERT_TRIGGERED' ELSE 'OK' END AS alert_status,
  CURRENT_TIMESTAMP() AS checked_at
FROM {orders_fq}
WHERE amount_usd <= 0 OR order_status <> 'PAID'
GROUP BY region
""")

display(spark.table(alert_fq))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Complete Multi-Task Modular DAB Reference (`resources/lakeflow_jobs_master_job.yml`)
# MAGIC Every task key below is verified against the official Declarative Automation Bundles Job Task Types reference:
# MAGIC - **`notebook_task`** — run notebooks with dynamic parameters
# MAGIC - **`pipeline_task`** — trigger a Lakeflow Spark Declarative Pipeline (`pipeline_id`)
# MAGIC - **`sql_task`** — execute workspace/Git `.sql` files, queries, or SQL alerts on a SQL Warehouse (`warehouse_id`)
# MAGIC - **`dbt_task`** — run `dbt deps`, `dbt seed`, `dbt run` directly against a SQL Warehouse
# MAGIC - **`python_wheel_task` / `spark_python_task`** — run packaged Python wheels (`package_name`, `entry_point`) or scripts
# MAGIC - **`run_job_task`** — compose modular sub-jobs (`job_id: ${resources.jobs.<sub_job>.id}`)
# MAGIC - **`dashboard_task`** — refresh AI/BI Dashboards immediately after Gold tables update
# MAGIC - **`webhook_notifications` + `notification_settings`** — route `on_failure`, `on_success`, and `on_duration_warning_threshold_exceeded` to Slack, Teams, or PagerDuty with `alert_on_last_attempt: true`.
