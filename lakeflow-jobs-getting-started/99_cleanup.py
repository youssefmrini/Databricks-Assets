# Databricks notebook source
# DBTITLE 1,99 — Guarded Cleanup of All Showcase Tables & Schema
# MAGIC %md
# MAGIC # 99 · Cleanup (`youssef_demo.lakeflow_jobs_getting_started`)
# MAGIC Drops every showcase table, including the manifest transfer audit and routed partitions.
# MAGIC Keep `drop_schema=false` to preserve the schema and volumes, or use `true` to remove the dedicated
# MAGIC demo schema and its contents with `CASCADE`. Stop active demo runs before cleanup.
# MAGIC Protected shared schema names are rejected before any destructive operation.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
dbutils.widgets.dropdown("drop_schema", "true", ["true", "false"], "Drop dedicated schema too?")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
DROP_SCHEMA = dbutils.widgets.get("drop_schema").strip()
for identifier_name, identifier_value in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"^[A-Za-z_][A-Za-z0-9_]*$", identifier_value):
        raise ValueError(f"Invalid SQL identifier for {identifier_name}")
if SCHEMA.lower() in {"default", "information_schema", "system", "main", "public"}:
    raise ValueError("Refusing cleanup in a protected shared schema.")
if DROP_SCHEMA not in {"true", "false"}:
    raise ValueError("drop_schema must be true or false.")

table_names = [
    "task_value_routed_partitions", "task_value_manifest_audit", "parameterized_run_audit",
    "raw_orders", "demo_job_run_timeline", "regional_revenue_summary", "bronze_orders_arrivals",
    "gold_orders_by_region", "serverless_job_sla_metrics", "gold_executive_mart",
    "sql_quality_alerts", "job_acl_reference", "job_ops_health_checks",
    "multi_trigger_backfill_audit", "job_health_evaluations", "notification_routing_audit",
    "jobs_finops_chargeback", "sql_alert_evaluations", "agentic_task_catalog",
]
for table_name in table_names:
    spark.sql(f"DROP TABLE IF EXISTS `{CATALOG}`.`{SCHEMA}`.`{table_name}`")
print(f"Removed {len(table_names)} showcase tables if present.")
if DROP_SCHEMA == "true":
    spark.sql(f"DROP SCHEMA IF EXISTS `{CATALOG}`.`{SCHEMA}` CASCADE")
    print(f"Dropped dedicated schema `{CATALOG}`.`{SCHEMA}` and its contents.")
else:
    print("Preserved the demo schema and volumes.")
