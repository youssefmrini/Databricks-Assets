# Databricks notebook source
# MAGIC %md
# MAGIC # Setup
# MAGIC Creates the demo schema and empty Delta tables for shipment manifests and audit records. Safe to rerun.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "lakeflow_jobs_task_values")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"\w+", x) for x in (catalog, schema)), "use plain catalog and schema names"

# The marker proves this demo owns the schema. Cleanup checks it before dropping anything.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} WITH DBPROPERTIES ('demo' = 'lakeflow-jobs-task-values')")
info = {r[0]: r[1] for r in spark.sql(f"DESCRIBE SCHEMA EXTENDED {catalog}.{schema}").collect()}
assert "(demo,lakeflow-jobs-task-values)" in (info.get("Properties") or ""), f"{catalog}.{schema} exists and is not from this demo. Pick another schema."
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create shipment, audit, and rollup tables
# MAGIC Every table includes a table comment and runs on Unity Catalog managed Delta storage.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS shipment_batches (
# MAGIC   shipment_id STRING COMMENT 'Deterministic shipment identifier',
# MAGIC   region STRING COMMENT 'Distribution region code',
# MAGIC   carrier STRING COMMENT 'Carrier name',
# MAGIC   delay_minutes INT COMMENT 'Minutes past promised SLA window',
# MAGIC   sla_breached BOOLEAN COMMENT 'True when delay exceeds 30 minutes',
# MAGIC   route_notes STRING COMMENT 'Structured route metadata included in task manifests'
# MAGIC ) COMMENT 'Synthetic supply-chain shipments used to assemble multi-MB task value manifests'

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS manifest_audit (
# MAGIC   stage STRING COMMENT 'Pipeline checkpoint (published or received)',
# MAGIC   task_key STRING COMMENT 'Source Lakeflow Jobs task key',
# MAGIC   value_key STRING COMMENT 'Task value key name',
# MAGIC   payload_bytes BIGINT COMMENT 'UTF-8 JSON byte length of the task value',
# MAGIC   record_count INT COMMENT 'Number of records carried inside the manifest',
# MAGIC   sha256_digest STRING COMMENT 'SHA-256 digest of canonical JSON payload'
# MAGIC ) COMMENT 'Byte-exact audit log comparing upstream published and downstream received task values'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create downstream SLA rollup table
# MAGIC Populated by the downstream task from the manifest delivered over Lakeflow Jobs task values.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS region_rollup (
# MAGIC   region STRING COMMENT 'Distribution region code',
# MAGIC   shipments INT COMMENT 'Total shipments counted from the task value manifest',
# MAGIC   breached INT COMMENT 'Shipments exceeding the 30-minute SLA threshold',
# MAGIC   avg_delay_minutes DOUBLE COMMENT 'Mean delay in minutes across the region'
# MAGIC ) COMMENT 'Downstream per-region SLA rollup computed directly from Lakeflow Jobs task values'
