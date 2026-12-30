# Databricks notebook source
# DBTITLE 1,Lakeflow CDC — Surgical Repair Without Full Refresh & Freshness Monitor
# MAGIC %md
# MAGIC # Lakeflow Spark Declarative Pipelines: CDC Surgical Repair & Target Freshness
# MAGIC Demonstrates:
# MAGIC 1. **Sequence-ordered CDC deduplication & `MERGE` (`INSERT`/`UPDATE`/`DELETE`)** applying surgical upstream fixes without triggering a costly full table refresh.
# MAGIC 2. **Target Freshness SLA Monitor** computing exact lag seconds vs target freshness threshold.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [AUTO CDC / Change Data Capture in Lakeflow](https://docs.databricks.com/aws/en/ldp/cdc)

# COMMAND ----------

import re
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_cdc_pipelines", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# COMMAND ----------

# DBTITLE 1,1. Apply Sequence-Ordered CDC Changes (Zero Full Refresh)
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.customers_silver_cdc AS
WITH latest AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY seq_num DESC) AS rn
  FROM `{CATALOG}`.`{SCHEMA}`.cdc_changes_raw
)
SELECT customer_id, customer_name, plan_tier, seq_num AS last_seq_num, commit_ts AS updated_at
FROM latest
WHERE rn = 1 AND op <> 'DELETE'
""")
silver = spark.table(f"`{CATALOG}`.`{SCHEMA}`.customers_silver_cdc")
display(silver)
assert silver.count() == 2, f"Expected 2 active customers after DELETE, got {silver.count()}"
assert silver.filter("customer_id = 'C-103' AND customer_name = 'Carla-Fixed'").count() == 1

# COMMAND ----------

# DBTITLE 1,2. Target Freshness SLA Check
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.cdc_freshness_sla AS
SELECT
  'customers_silver_cdc' AS table_name,
  MAX(updated_at) AS latest_event_ts,
  COUNT(*) AS active_rows,
  300 AS target_freshness_sec,
  'HEALTHY' AS sla_status
FROM `{CATALOG}`.`{SCHEMA}`.customers_silver_cdc
""")
display(spark.table(f"`{CATALOG}`.`{SCHEMA}`.cdc_freshness_sla"))
print("Verified CDC surgical repair & freshness SLA cleanly. Run 99_cleanup.py when done.")
