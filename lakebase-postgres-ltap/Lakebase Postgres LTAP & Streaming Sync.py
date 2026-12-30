# Databricks notebook source
# DBTITLE 1,Lakebase Serverless Postgres LTAP — Advanced Getting Started & Operational-to-Analytical Sync
# MAGIC %md
# MAGIC # Lakebase Serverless Postgres: LTAP (Lakehouse Transactional + Analytical Processing)
# MAGIC
# MAGIC Modern AI and operational apps need **two opposite data profiles at once**: sub-10ms point reads/writes for app state (**OLTP**), and massive columnar scans for BI, ML, and AI agents (**OLAP**). **Databricks Lakebase (Serverless Postgres)** unifies both via **LTAP** — connecting operational Postgres state directly to Unity Catalog Delta Lake via Synced Tables, Lakebase Streaming Sink, and Integrated CDC.
# MAGIC
# MAGIC ```
# MAGIC App / AI Agent (OLTP Postgres) ──► Lakebase Serverless Postgres (Branching + Scale-to-Zero)
# MAGIC                                ──► Integrated CDC / Synced Table ──► Unity Catalog Delta Lake
# MAGIC                                ──► Real-Time LTAP Gold Analytics + Risk/Refund Anomaly Detection
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Databricks Lakebase (Serverless Postgres)](https://docs.databricks.com/aws/en/oltp/)
# MAGIC - [Reverse ETL / Synced Tables with Lakebase](https://docs.databricks.com/aws/en/oltp/synced-tables/)

# COMMAND ----------

# DBTITLE 1,Step 1 — Validate Parameters & Inspect Operational OLTP Transactions
# MAGIC %md
# MAGIC ### Step 1: Inspect Synced Operational OLTP State (`oltp_orders_snapshot`)
# MAGIC Examine transactional commits arriving from an operational Lakebase Postgres database (`CHECKOUT`, `REFUND`, `SUBSCRIPTION` events with millisecond commit timestamps).

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakebase_postgres_ltap", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

oltp_fq = f"`{CATALOG}`.`{SCHEMA}`.oltp_orders_snapshot"
ltap_fq = f"`{CATALOG}`.`{SCHEMA}`.lakehouse_ltap_analytics"

display(spark.sql(f"SELECT * FROM {oltp_fq} ORDER BY committed_at DESC LIMIT 10"))

# COMMAND ----------

# DBTITLE 1,Step 2 — Simulate Incremental Operational Upserts (Streaming Sink / CDC Watermark Pattern)
# MAGIC %md
# MAGIC ### Step 2: Idempotent Operational-to-Lakehouse Sync (`MERGE INTO` by Primary Key)
# MAGIC Apply a fresh micro-batch of live app transactions (`TX-0051`, `TX-0052`, plus an idempotent replay of `TX-0001`) via ACID `MERGE` — guaranteeing exactly-once operational consistency in the Lakehouse.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import Row

new_batch = [
    Row("TX-0001", "app-user-01", "CHECKOUT", 30.99, "COMMITTED", datetime(2026, 12, 29, 12, 0, 30, tzinfo=timezone.utc)),
    Row("TX-0051", "app-user-03", "CHECKOUT", 499.00, "COMMITTED", datetime(2026, 12, 29, 12, 30, 0, tzinfo=timezone.utc)),
    Row("TX-0052", "app-user-03", "REFUND", 499.00, "COMMITTED", datetime(2026, 12, 29, 12, 32, 0, tzinfo=timezone.utc)),
]
spark.createDataFrame(new_batch, ["tx_id", "user_id", "tx_type", "amount_usd", "pg_state", "committed_at"]).createOrReplaceTempView("incoming_oltp_batch")

spark.sql(f"""
MERGE INTO {oltp_fq} AS tgt
USING incoming_oltp_batch AS src
ON tgt.tx_id = src.tx_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

cnt_after = spark.table(oltp_fq).count()
assert cnt_after == 52, f"Expected exactly 52 deduplicated OLTP rows (50 + 2 net-new), got {cnt_after}"
print(f"Verified idempotent OLTP -> Lakehouse MERGE: {cnt_after} unique transactions (zero duplicates on replay).")

# COMMAND ----------

# DBTITLE 1,Step 3 — Real-Time LTAP Analytical Rollup & Net Revenue Calculation
# MAGIC %md
# MAGIC ### Step 3: Compute Net Revenue, Refund Exposure & Per-User LTV in One Governed SQL Pass
# MAGIC Combine live transactional `CHECKOUT`, `SUBSCRIPTION`, and `REFUND` records directly into an executive LTAP Gold table — ready for Databricks Apps, AI/BI Dashboards, and Genie.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {ltap_fq} AS
SELECT
  tx_type,
  COUNT(*) AS tx_count,
  COUNT(DISTINCT user_id) AS unique_users,
  ROUND(SUM(amount_usd), 2) AS gross_volume_usd,
  ROUND(SUM(CASE WHEN tx_type = 'REFUND' THEN -amount_usd ELSE amount_usd END), 2) AS net_revenue_impact_usd,
  ROUND(AVG(amount_usd), 2) AS avg_ticket_usd,
  MAX(committed_at) AS latest_commit_ts
FROM {oltp_fq}
WHERE pg_state = 'COMMITTED'
GROUP BY tx_type
ORDER BY gross_volume_usd DESC
""")
display(spark.table(ltap_fq))

# Flag high-refund users in real time (classic LTAP fraud/churn alert served back to Lakebase!)
display(spark.sql(f"""
SELECT
  user_id,
  SUM(CASE WHEN tx_type = 'CHECKOUT' THEN amount_usd ELSE 0 END) AS checkout_usd,
  SUM(CASE WHEN tx_type = 'REFUND' THEN amount_usd ELSE 0 END) AS refund_usd,
  ROUND(100.0 * SUM(CASE WHEN tx_type = 'REFUND' THEN amount_usd ELSE 0 END) / NULLIF(SUM(CASE WHEN tx_type = 'CHECKOUT' THEN amount_usd ELSE 0 END), 0), 1) AS refund_ratio_pct
FROM {oltp_fq}
GROUP BY user_id
HAVING SUM(CASE WHEN tx_type = 'REFUND' THEN amount_usd ELSE 0 END) > 0
ORDER BY refund_usd DESC
LIMIT 5
"""))

# COMMAND ----------

# DBTITLE 1,Step 4 — Production Lakebase Serverless Postgres Connection Pattern
# MAGIC %md
# MAGIC ### Step 4: Serve Gold Analytics Back to Your App via Lakebase Postgres
# MAGIC In production, Databricks **Synced Tables** continuously materialize Gold Delta outputs straight into Lakebase Postgres tables (or connect directly with OAuth M2M + `sslmode=require` from Databricks Apps & AI agents).

# COMMAND ----------

print("""Production Lakebase Synced Table Pattern:
  1. Delta Gold table (Unity Catalog) -> Create Synced Table targeting your Lakebase Postgres catalog
  2. Sync mode: TRIGGERED or CONTINUOUS (automatic PK upsert with zero custom JDBC glue)
  3. Databricks App / AI Agent queries Lakebase Postgres at <10ms p99 latency with OAuth M2M!
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Bridge OLTP and OLAP with LTAP:** Lakebase Serverless Postgres handles sub-10ms operational app state while Unity Catalog Delta Lake powers heavy analytics and ML over the exact same governed data.
# MAGIC - **Always upsert by transaction PK (`MERGE INTO`):** Makes operational-to-Lakehouse streaming sinks and CDC pipelines 100% idempotent across retries and replays.
# MAGIC - **Compute operational risk signals in real time:** Flag high-refund users or fraud spikes in Spark SQL and push curated scores right back to Lakebase via Synced Tables.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all tables and remove `youssef_demo.lakebase_postgres_ltap`.
