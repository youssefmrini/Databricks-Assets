# Databricks notebook source
# DBTITLE 1,04 — Multiple Append Flows, One-Time Historical Backfill & External Sinks
# MAGIC %md
# MAGIC # 04 · Multiple `@dp.append_flow` Streams, Historical Backfills (`once=True`) & Sinks
# MAGIC
# MAGIC **Why It's Useful:** Feed multiple independent regional streams (`us_telemetry_flow` + `eu_telemetry_flow`) AND a one-time historical backfill (`once=True`) into **one unified Streaming Table** with zero duplicate jobs — then stream high-latency alerts straight out to Delta, Apache Kafka, or custom Python destinations via **`dp.create_sink`**.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Load and process data incrementally with flows](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow)
# MAGIC - [Stream records to external services with sinks](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-sink)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

unified_df = spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.telemetry_unified_st ORDER BY event_id")
sink_df = spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.high_latency_alerts_sink ORDER BY latency_ms DESC")

print(f"Unified Streaming Table rows (US + EU + one-time backfill): {unified_df.count()}")
display(unified_df)

print(f"High-Latency Delta Sink alerts (latency_ms >= 150): {sink_df.count()}")
display(sink_df)

assert unified_df.count() == 6, f"Expected 6 unified rows (2 US + 2 EU + 2 backfill), got {unified_df.count()}"
assert sink_df.count() >= 2, f"Expected >= 2 sink alerts, got {sink_df.count()}"
print("Verified multi-source @dp.append_flow, once=True backfill, and dp.create_sink cleanly!")
