# Databricks notebook source
# DBTITLE 1,Lakebase Serverless Postgres — LTAP Analytics & Streaming Sink
# MAGIC %md
# MAGIC # Lakebase Serverless Postgres: LTAP (Lakehouse Transactional + Analytical Processing)
# MAGIC Combines sub-10ms operational Postgres state (**Lakebase**) with **Unity Catalog Delta Lake** via Synced Tables, Lakebase Streaming Sink, and Postgres Integrated CDC — zero brittle ETL glue.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Databricks Lakebase (Serverless Postgres)](https://docs.databricks.com/aws/en/oltp/)

# COMMAND ----------

import re
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakebase_postgres_ltap", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# COMMAND ----------

# DBTITLE 1,1. Run Real-Time LTAP Analytical Rollup Over Synced Operational Transactions
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.lakehouse_ltap_analytics AS
SELECT
  tx_type,
  COUNT(*) AS tx_count,
  COUNT(DISTINCT user_id) AS unique_users,
  ROUND(SUM(amount_usd), 2) AS gross_volume_usd,
  ROUND(AVG(amount_usd), 2) AS avg_ticket_usd,
  MAX(committed_at) AS latest_commit_ts
FROM `{CATALOG}`.`{SCHEMA}`.oltp_orders_snapshot
WHERE pg_state = 'COMMITTED'
GROUP BY tx_type
ORDER BY gross_volume_usd DESC
""")
out = spark.table(f"`{CATALOG}`.`{SCHEMA}`.lakehouse_ltap_analytics")
display(out)
assert out.count() == 3
print("Verified Lakebase LTAP analytical rollup cleanly. Run 99_cleanup.py when done.")
