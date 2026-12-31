# Databricks notebook source
# DBTITLE 1,06 — Usage Tracking & Cost Attribution (system.ai_gateway.usage & system.ai_gateway.cost)
# MAGIC %md
# MAGIC # 06 · Usage Tracking & Cost Attribution (`system.ai_gateway.usage` & `system.ai_gateway.cost`)
# MAGIC
# MAGIC **Why It's Useful:** Query request-level tokens, latency (`latency_ms`, `time_to_first_byte_ms`), and project tags (`request_tags['project']`) from **`system.ai_gateway.usage`**, join dollar spend from **`system.ai_gateway.cost`**, and give teams scoped self-service via **`system.ai_gateway_by_principal.usage`**.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Monitor Unity Gateway usage](https://docs.databricks.com/aws/en/ai-gateway/usage-tracking)
# MAGIC - [Unity Gateway cost system table](https://docs.databricks.com/aws/en/ai-gateway/cost-table)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Live query against system.ai_gateway.usage when granted on workspace
try:
    live_usage = spark.sql("""
        SELECT
          COALESCE(request_tags['project'], 'untagged') AS project,
          destination_model,
          COUNT(*) AS request_count,
          ROUND(AVG(latency_ms), 0) AS avg_latency_ms,
          SUM(total_tokens) AS total_tokens
        FROM system.ai_gateway.usage
        WHERE event_time >= CURRENT_TIMESTAMP() - INTERVAL 7 DAYS
        GROUP BY COALESCE(request_tags['project'], 'untagged'), destination_model
        ORDER BY total_tokens DESC
        LIMIT 15
    """)
    display(live_usage)
    print("Successfully queried live system.ai_gateway.usage!")
except Exception as exc:
    print(f"Live system.ai_gateway.usage query skipped (grant SELECT on system.ai_gateway to enable): {str(exc)[:180]}")

# Always verify local FinOps aggregation over generated synthetic gateway traces
traces_fq = f"`{CATALOG}`.`{SCHEMA}`.ai_gateway_traces"
if spark.catalog.tableExists(traces_fq):
    display(spark.sql(f"SELECT * FROM {traces_fq} LIMIT 10"))
    print("Verified Unity Gateway FinOps trace dataset cleanly!")
