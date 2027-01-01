# Databricks notebook source
# MAGIC %md
# MAGIC # Setup
# MAGIC Create your demo schema and empty Delta source, history, and partner tables. You have nothing to enable and can rerun this setup.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_append_merge_flows")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"\w+", x) for x in (catalog, schema)), "use plain catalog and schema names"

# The marker proves this demo owns the schema. Cleanup checks it before dropping anything.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} WITH DBPROPERTIES ('demo' = 'ldp-append-merge-flows')")
info = {r[0]: r[1] for r in spark.sql(f"DESCRIBE SCHEMA EXTENDED {catalog}.{schema}").collect()}
assert "(demo,ldp-append-merge-flows)" in (info.get("Properties") or ""), f"{catalog}.{schema} exists and is not from this demo. Pick another schema."
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Keep regional inputs separate
# MAGIC Give each source the same columns so you can add a region with its own [append flow](https://docs.databricks.com/aws/en/ldp/flow-examples).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS orders_us (
# MAGIC   order_id BIGINT, region STRING, amount DECIMAL(10,2), ordered_at TIMESTAMP
# MAGIC ) USING DELTA COMMENT 'Synthetic US orders: live regional input';
# MAGIC CREATE TABLE IF NOT EXISTS orders_eu (
# MAGIC   order_id BIGINT, region STRING, amount DECIMAL(10,2), ordered_at TIMESTAMP
# MAGIC ) USING DELTA COMMENT 'Synthetic EU orders: live regional input';
# MAGIC CREATE TABLE IF NOT EXISTS orders_apac (
# MAGIC   order_id BIGINT, region STRING, amount DECIMAL(10,2), ordered_at TIMESTAMP
# MAGIC ) USING DELTA COMMENT 'Synthetic APAC orders: new regional input';

# COMMAND ----------

# MAGIC %md
# MAGIC ## Give the partner a target outside pipeline ownership
# MAGIC Use two feed tables as the partner's delivery ledgers. A [sink](https://docs.databricks.com/aws/en/ldp/concepts/sinks) writes to each existing table. Pipeline full refreshes do not clear them.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS partner_feed (
# MAGIC   order_id BIGINT, region STRING, amount DECIMAL(10,2), ordered_at TIMESTAMP
# MAGIC ) USING DELTA COMMENT 'Partner delivery ledger for the append-flow pipeline';
# MAGIC CREATE TABLE IF NOT EXISTS partner_feed_union (
# MAGIC   order_id BIGINT, region STRING, amount DECIMAL(10,2), ordered_at TIMESTAMP
# MAGIC ) USING DELTA COMMENT 'Partner delivery ledger for the UNION pipeline';
# MAGIC CREATE TABLE IF NOT EXISTS orders_history (
# MAGIC   order_id BIGINT, region STRING, amount DECIMAL(10,2), ordered_at TIMESTAMP,
# MAGIC   batch STRING COMMENT 'Immutable backfill slice; each slice gets its own ONCE flow'
# MAGIC ) USING DELTA COMMENT 'Synthetic historical orders for one-time backfills';
