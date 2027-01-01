# Databricks notebook source
# MAGIC %md
# MAGIC # Generate data: a mobile release breaks revenue
# MAGIC Reset 1,000 deterministic synthetic orders: 20 NULL amounts, 15 negative amounts, and 10 missing customers, with five overlapping NULL cases. Only mobile rows are bad: 40 distinct orders, 45 rule failures. Run setup first.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_data_quality_expectations")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value) for value in (catalog, schema)), "Use plain identifiers"
namespace = f"{catalog}.{schema}"
properties = dict(spark.sql("DESCRIBE SCHEMA EXTENDED IDENTIFIER(:namespace)",
                           {"namespace": namespace}).toLocalIterator())
assert "(demo,ldp-data-quality-expectations)" in (properties.get("Properties") or ""), "Refusing to overwrite an unmarked schema"
spark.sql("USE IDENTIFIER(:namespace)", {"namespace": namespace})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Forty mobile orders need attention
# MAGIC IDs 1–20 have NULL amounts, 21–35 have negative amounts, and 16–20 plus 36–40 lack customers. Fixed dates and decimal amounts make reruns comparable.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE raw_orders
# MAGIC SELECT id AS order_id,
# MAGIC   CASE WHEN id BETWEEN 16 AND 20 OR id BETWEEN 36 AND 40
# MAGIC     THEN CAST(NULL AS BIGINT) ELSE 10000 + id END AS customer_id,
# MAGIC   CAST(CASE WHEN id <= 20 THEN NULL WHEN id <= 35 THEN -10
# MAGIC     ELSE 10 + (id % 90) END AS DECIMAL(10,2)) AS amount,
# MAGIC   date_add(DATE '2026-01-01', CAST(id % 28 AS INT)) AS order_date,
# MAGIC   CASE WHEN id <= 40 OR id % 2 = 0 THEN 'mobile' ELSE 'web' END AS source
# MAGIC FROM range(1, 1001);
# MAGIC SELECT source, count(*) AS orders,
# MAGIC   count_if(NOT coalesce(customer_id IS NOT NULL AND amount > 0, false)) AS bad_orders
# MAGIC FROM raw_orders GROUP BY source ORDER BY source;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Confirmed corrections come from the order system
# MAGIC Seed the synthetic order system's confirmed customer IDs and amounts for the 40 rejected orders. Repairs join these values instead of guessing revenue.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE order_corrections
# MAGIC SELECT id AS order_id, 10000 + id AS customer_id,
# MAGIC   CAST(10 + (id % 90) AS DECIMAL(10,2)) AS amount
# MAGIC FROM range(1, 41);
