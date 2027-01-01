# Databricks notebook source
# MAGIC %md
# MAGIC # Generate data
# MAGIC Resets 200 synthetic customers to on-time CRM events and prepares 62 late events in a temporary view. Fixed January 2027 dates make results deterministic. Callers use `%run` to share that view. `customer_id % 4` and `% 20` pick which customers upgrade, leave, or move.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_auto_cdc_scd1_scd2")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"\w+", name) for name in (catalog, schema)), "use plain catalog and schema names"
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## On-time events: 200 inserts, 50 upgrades, 10 deletes, 10 region changes

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE customer_events (customer_id, plan, monthly_price, region, op, event_at)
# MAGIC SELECT id, 'Starter', CAST(20 AS DECIMAL(10,2)), 'EU', 'INSERT', TIMESTAMP '2027-01-01'
# MAGIC FROM range(1, 201)
# MAGIC UNION ALL
# MAGIC SELECT id, 'Enterprise', CAST(500 AS DECIMAL(10,2)), 'EU', 'UPDATE', TIMESTAMP '2027-01-21'
# MAGIC FROM range(1, 201) WHERE id % 4 = 0
# MAGIC UNION ALL
# MAGIC SELECT id, NULL, CAST(NULL AS DECIMAL(10,2)), NULL, 'DELETE', TIMESTAMP '2027-01-26'
# MAGIC FROM range(1, 201) WHERE id % 20 = 1
# MAGIC UNION ALL
# MAGIC SELECT id, 'Starter', CAST(20 AS DECIMAL(10,2)), 'US', 'UPDATE', TIMESTAMP '2027-01-08'
# MAGIC FROM range(1, 201) WHERE id % 20 = 2;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Late events: 60 earlier plan changes and two malformed records

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW late_events AS
# MAGIC SELECT id AS customer_id, 'Pro' AS plan, CAST(100 AS DECIMAL(10,2)) AS monthly_price,
# MAGIC        'EU' AS region, 'UPDATE' AS op, TIMESTAMP '2027-01-11' AS event_at
# MAGIC FROM range(1, 201) WHERE id % 4 = 0
# MAGIC UNION ALL
# MAGIC SELECT id, 'Pro', CAST(100 AS DECIMAL(10,2)), 'EU', 'UPDATE', TIMESTAMP '2027-01-13'
# MAGIC FROM range(1, 201) WHERE id % 20 = 1
# MAGIC UNION ALL
# MAGIC SELECT id, 'Pro', CAST(100 AS DECIMAL(10,2)), 'EU', 'UPDATE', CAST(NULL AS TIMESTAMP)
# MAGIC FROM range(3, 4)
# MAGIC UNION ALL
# MAGIC SELECT CAST(NULL AS BIGINT), 'Pro', CAST(100 AS DECIMAL(10,2)), 'EU', 'UPDATE', TIMESTAMP '2027-01-11'
# MAGIC FROM range(1);

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE comparison: clear the previous run

# COMMAND ----------

# MAGIC %sql
# MAGIC TRUNCATE TABLE customers_merge;
