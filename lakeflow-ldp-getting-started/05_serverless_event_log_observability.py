# Databricks notebook source
# DBTITLE 1,05 — Serverless Pipelines, Dry Runs, Selective Refresh & Event Log Observability
# MAGIC %md
# MAGIC # 05 · Serverless Pipelines, Dry Runs, Selective Refresh & `system.lakeflow.pipeline_events`
# MAGIC
# MAGIC **Why It's Useful:** Run **Dry runs** to validate pipeline DAGs before spending compute, selectively refresh individual tables (`refresh_selection` / `full_refresh_selection`), and query **`system.lakeflow.pipeline_events`** in SQL to track expectation drop rates, flow throughput (`num_output_rows`), and lineage across every update.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Monitor pipelines and event logs](https://docs.databricks.com/aws/en/ldp/observability)
# MAGIC - [Event log schema reference](https://docs.databricks.com/aws/en/ldp/monitor-event-log-schema)
# MAGIC - [Run a pipeline update (Dry run & Selective refresh)](https://docs.databricks.com/aws/en/ldp/updates)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Query live system.lakeflow.pipeline_events when access is granted on the workspace
try:
    events_df = spark.sql("""
        SELECT
          timestamp,
          origin.pipeline_name AS pipeline_name,
          origin.flow_name AS flow_name,
          event_type,
          details:flow_progress.status::STRING AS flow_status,
          details:flow_progress.metrics.num_output_rows::BIGINT AS output_rows,
          details:flow_progress.data_quality.dropped_records::BIGINT AS dropped_records,
          message
        FROM system.lakeflow.pipeline_events
        WHERE event_type = 'flow_progress'
          AND timestamp >= CURRENT_TIMESTAMP() - INTERVAL 7 DAYS
        ORDER BY timestamp DESC
        LIMIT 25
    """)
    display(events_df)
    print("Successfully queried live system.lakeflow.pipeline_events!")
except Exception as exc:
    print(f"Live system.lakeflow.pipeline_events query skipped (grant SELECT on system.lakeflow to enable): {str(exc)[:180]}")

# Verify summary across all pipeline datasets created in this schema
summary_df = spark.sql(f"""
SELECT 'orders_bronze_st' AS dataset, COUNT(*) AS row_count FROM `{CATALOG}`.`{SCHEMA}`.orders_bronze_st
UNION ALL SELECT 'orders_silver_clean', COUNT(*) FROM `{CATALOG}`.`{SCHEMA}`.orders_silver_clean
UNION ALL SELECT 'orders_silver_quarantine', COUNT(*) FROM `{CATALOG}`.`{SCHEMA}`.orders_silver_quarantine
UNION ALL SELECT 'orders_gold_by_region_mv', COUNT(*) FROM `{CATALOG}`.`{SCHEMA}`.orders_gold_by_region_mv
UNION ALL SELECT 'customers_scd1_current', COUNT(*) FROM `{CATALOG}`.`{SCHEMA}`.customers_scd1_current
UNION ALL SELECT 'customers_scd2_history', COUNT(*) FROM `{CATALOG}`.`{SCHEMA}`.customers_scd2_history
UNION ALL SELECT 'telemetry_unified_st', COUNT(*) FROM `{CATALOG}`.`{SCHEMA}`.telemetry_unified_st
UNION ALL SELECT 'high_latency_alerts_sink', COUNT(*) FROM `{CATALOG}`.`{SCHEMA}`.high_latency_alerts_sink
""")
display(summary_df)
