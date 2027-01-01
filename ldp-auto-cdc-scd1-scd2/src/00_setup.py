# Databricks notebook source
# MAGIC %md
# MAGIC # Setup
# MAGIC Creates the owned schema and two empty Delta tables. Nothing to enable; the serverless pipeline creates the SCD1 and SCD2 targets. Safe to rerun.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_auto_cdc_scd1_scd2")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"\w+", x) for x in (catalog, schema)), "use plain catalog and schema names"

# The marker proves this demo owns the schema. Cleanup checks it before dropping anything.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} WITH DBPROPERTIES ('demo' = 'ldp-auto-cdc-scd1-scd2')")
info = {r[0]: r[1] for r in spark.sql(f"DESCRIBE SCHEMA EXTENDED {catalog}.{schema}").collect()}
assert "(demo,ldp-auto-cdc-scd1-scd2)" in (info.get("Properties") or ""), f"{catalog}.{schema} exists and is not from this demo. Pick another schema."
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Keep source events separate from pipeline-owned targets
# MAGIC Only these two tables are created here. [AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc) owns `customers_current` and `customers_history` in the pipeline.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS customer_events (
# MAGIC   customer_id BIGINT,
# MAGIC   plan STRING,
# MAGIC   monthly_price DECIMAL(10,2),
# MAGIC   region STRING,
# MAGIC   op STRING COMMENT 'CRM operation: INSERT, UPDATE, or DELETE',
# MAGIC   event_at TIMESTAMP COMMENT 'Business event time; orders changes independently of arrival'
# MAGIC ) COMMENT 'Synthetic CRM change events; append-only between demo resets';
# MAGIC CREATE TABLE IF NOT EXISTS customers_merge (
# MAGIC   customer_id BIGINT,
# MAGIC   plan STRING,
# MAGIC   monthly_price DECIMAL(10,2),
# MAGIC   region STRING,
# MAGIC   event_at TIMESTAMP
# MAGIC ) COMMENT 'Batch-local MERGE comparison without cross-batch sequence protection';
