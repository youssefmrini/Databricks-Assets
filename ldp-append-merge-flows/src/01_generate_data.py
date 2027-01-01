# Databricks notebook source
# MAGIC %md
# MAGIC # Generate deterministic retail orders
# MAGIC Reset three regions to 100 synthetic orders each. Add 300 history orders in batch 2025 and 200 in batch 2024. A [full refresh](https://docs.databricks.com/aws/en/ldp/full-refresh-st) restarts the flow writing to the sink, appending everything again without ever clearing the sink. Never overwrite production streaming sources this way.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clear checkpoints for removed flows
# MAGIC Dropping pipeline tables is a demo reset we measured to work, needed because a full refresh skips flows absent from the definition. In production, [do not reuse a flow name](https://docs.databricks.com/aws/en/ldp/flow-examples#separate-flow).

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_append_merge_flows")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"\w+", value) for value in (catalog, schema)), "use plain catalog and schema names"
info = {row[0]: row[1] for row in spark.sql(f"DESCRIBE SCHEMA EXTENDED {catalog}.{schema}").collect()}
assert "(demo,ldp-append-merge-flows)" in (info.get("Properties") or ""), f"Refusing to reset {catalog}.{schema}: not created by this demo. Run ./demo.sh up first."
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## US orders: 1001 through 1100
# MAGIC Use fixed January 2027 timestamps so you can recognize replayed rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE orders_us
# MAGIC SELECT 1001 + id, 'us', CAST(10 + id / 10 AS DECIMAL(10,2)),
# MAGIC        timestampadd(SECOND, id, TIMESTAMP '2027-01-01 00:00:00')
# MAGIC FROM range(100);

# COMMAND ----------

# MAGIC %md
# MAGIC ## EU orders: 2001 through 2100
# MAGIC Use separate identifiers so you can detect missing regions and repeated delivery.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE orders_eu
# MAGIC SELECT 2001 + id, 'eu', CAST(20 + id / 10 AS DECIMAL(10,2)),
# MAGIC        timestampadd(SECOND, id, TIMESTAMP '2027-01-02 00:00:00')
# MAGIC FROM range(100);

# COMMAND ----------

# MAGIC %md
# MAGIC ## APAC orders: 3001 through 3100
# MAGIC Create APAC now, but leave it out of both pipelines' first update.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE orders_apac
# MAGIC SELECT 3001 + id, 'apac', CAST(30 + id / 10 AS DECIMAL(10,2)),
# MAGIC        timestampadd(SECOND, id, TIMESTAMP '2027-01-03 00:00:00')
# MAGIC FROM range(100);

# COMMAND ----------

# MAGIC %md
# MAGIC ## History is separate from the live sources
# MAGIC Use identifiers 5001–5300 for batch 2025 and 4001–4200 for batch 2024. Alternate US and EU in both batches. Reset the two partner ledgers only here, never inside a pipeline refresh.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE orders_history
# MAGIC SELECT CASE WHEN id < 300 THEN 5001 + id ELSE 4001 + id - 300 END,
# MAGIC        CASE WHEN id % 2 = 0 THEN 'us' ELSE 'eu' END,
# MAGIC        CAST(40 + id / 10 AS DECIMAL(10,2)),
# MAGIC        timestampadd(SECOND, id, CASE WHEN id < 300
# MAGIC          THEN TIMESTAMP '2025-01-01 00:00:00' ELSE TIMESTAMP '2024-01-01 00:00:00' END),
# MAGIC        CASE WHEN id < 300 THEN '2025' ELSE '2024' END
# MAGIC FROM range(500);
# MAGIC TRUNCATE TABLE partner_feed;
# MAGIC TRUNCATE TABLE partner_feed_union;
# MAGIC DROP TABLE IF EXISTS orders;
# MAGIC DROP TABLE IF EXISTS orders_union;
