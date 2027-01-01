# Databricks notebook source
# MAGIC %md
# MAGIC # Setup
# MAGIC Creates the owned schema, landing volume, and empty product dimension. Safe to rerun.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_streaming_tables_materialized_views")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"\w+", x) for x in (catalog, schema)), "use plain catalog and schema names"

# The marker proves this demo owns the schema. Cleanup checks it before dropping anything.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} WITH DBPROPERTIES ('demo' = 'ldp-streaming-tables-materialized-views')")
info = {r[0]: r[1] for r in spark.sql(f"DESCRIBE SCHEMA EXTENDED {catalog}.{schema}").collect()}
assert "(demo,ldp-streaming-tables-materialized-views)" in (info.get("Properties") or ""), f"{catalog}.{schema} exists and is not from this demo. Pick another schema."
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare a dimension for materialized views
# MAGIC [Row tracking and deletion vectors](https://docs.databricks.com/aws/en/ldp/incremental-refresh) help incremental refresh. The bundle configures serverless; there is no notebook toggle for streaming tables or materialized views.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS landing COMMENT 'Synthetic JSON order batches for this demo';
# MAGIC CREATE TABLE IF NOT EXISTS products (
# MAGIC   product_id BIGINT, category STRING, price DECIMAL(10,2)
# MAGIC ) USING DELTA
# MAGIC COMMENT 'Synthetic product dimension; category changes contrast streaming and batch semantics'
# MAGIC TBLPROPERTIES ('delta.enableRowTracking' = 'true', 'delta.enableDeletionVectors' = 'true');
# MAGIC SHOW TBLPROPERTIES products ('delta.enableRowTracking');
# MAGIC SHOW TBLPROPERTIES products ('delta.enableDeletionVectors');
