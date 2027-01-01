# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: reserve an isolated schema
# MAGIC Nothing to enable for expectations. Create a marked schema and an empty Delta source. Refuse an existing schema without this demo's marker before creating tables.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_data_quality_expectations")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value) for value in (catalog, schema)), "Use plain identifiers"
namespace = f"{catalog}.{schema}"
spark.sql("CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:namespace) "
          "WITH DBPROPERTIES ('demo' = 'ldp-data-quality-expectations')", {"namespace": namespace})
properties = dict(spark.sql("DESCRIBE SCHEMA EXTENDED IDENTIFIER(:namespace)",
                           {"namespace": namespace}).toLocalIterator())
assert "(demo,ldp-data-quality-expectations)" in (properties.get("Properties") or ""), "Schema is not owned by this demo"
spark.sql("USE IDENTIFIER(:namespace)", {"namespace": namespace})

# COMMAND ----------

# MAGIC %md
# MAGIC ## The source is ready for deterministic orders
# MAGIC Pipelines own their output tables. Setup creates the appendable source and confirmed corrections; generation resets both before each independent walkthrough.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS raw_orders (
# MAGIC   order_id BIGINT,
# MAGIC   customer_id BIGINT,
# MAGIC   amount DECIMAL(10,2),
# MAGIC   order_date DATE,
# MAGIC   source STRING
# MAGIC ) USING DELTA
# MAGIC COMMENT 'Synthetic shop orders; mobile rows deliberately violate quality rules';
# MAGIC SELECT count(*) AS existing_source_rows FROM raw_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS order_corrections (
# MAGIC   order_id BIGINT,
# MAGIC   customer_id BIGINT,
# MAGIC   amount DECIMAL(10,2)
# MAGIC ) USING DELTA
# MAGIC COMMENT 'Values confirmed by the order system for rejected orders';
