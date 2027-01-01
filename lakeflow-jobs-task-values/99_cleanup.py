# Databricks notebook source
# DBTITLE 1,Clean up dedicated showcase assets
# MAGIC %md
# MAGIC # Clean up the task-values demo
# MAGIC Deletes the five showcase Delta tables. With `drop_schema=true`, also removes the
# MAGIC entire selected schema **including any other contents**. Use only a dedicated demo
# MAGIC schema; choose `false` to keep the schema and all non-showcase assets.

# COMMAND ----------
import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "lakeflow_jobs_task_values")
dbutils.widgets.dropdown("drop_schema", "true", ["true", "false"])

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
DROP_SCHEMA = dbutils.widgets.get("drop_schema")
for identifier in (CATALOG, SCHEMA):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier):
        raise ValueError(f"Invalid SQL identifier: {identifier!r}")
if SCHEMA.lower() in {"default", "information_schema", "system", "main", "public"}:
    raise ValueError(f"Refusing cleanup in protected schema: {SCHEMA}")
if CATALOG.lower() == "system":
    raise ValueError("Refusing cleanup in the system catalog")
if DROP_SCHEMA not in {"true", "false"}:
    raise ValueError("drop_schema must be true or false")

NAMESPACE = f"`{CATALOG}`.`{SCHEMA}`"
for table_name in (
    "task_value_handoff_audit",
    "region_sla_summary",
    "manifest_shard_reconciliation",
    "shard_catalog",
    "raw_order_events",
):
    spark.sql(f"DROP TABLE IF EXISTS {NAMESPACE}.`{table_name}`")
    print(f"Dropped showcase table if present: {CATALOG}.{SCHEMA}.{table_name}")
if DROP_SCHEMA == "true":
    spark.sql(f"DROP SCHEMA IF EXISTS {NAMESPACE} CASCADE")
    print(f"Dropped dedicated schema if present: {CATALOG}.{SCHEMA}")
else:
    print(f"Preserved schema: {CATALOG}.{SCHEMA}")
