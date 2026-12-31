# Databricks notebook source
# DBTITLE 1,00 — Setup Sample Data for Lakeflow Spark Declarative Pipelines (LDP) Series
# MAGIC %md
# MAGIC # 00 · Setup Sample Data (`youssef_demo.lakeflow_ldp_getting_started`)
# MAGIC
# MAGIC Seeds a Unity Catalog Volume with **Auto Loader JSON order events**, **multi-region telemetry streams** (`us`, `eu`), **historical backfill JSON**, **customer CDC events** (`INSERT` / `UPDATE` / `DELETE` + out-of-order sequence), and **payment records** (including invalid rows to exercise Expectations & Quarantine).
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Lakeflow Spark Declarative Pipelines Overview](https://docs.databricks.com/aws/en/ldp/)

# COMMAND ----------

import json
import re
from datetime import datetime, timedelta, timezone

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.raw_landing")

base_vol = f"/Volumes/{CATALOG}/{SCHEMA}/raw_landing"

# 1. Auto Loader JSON orders (Streaming Table + Materialized View demo)
orders = [
    {"order_id": "O-101", "customer_id": "C-01", "region": "us", "amount_usd": 420.0, "order_ts": "2026-12-01T10:00:00Z"},
    {"order_id": "O-102", "customer_id": "C-02", "region": "eu", "amount_usd": 890.0, "order_ts": "2026-12-01T10:05:00Z"},
    {"order_id": "O-103", "customer_id": "C-03", "region": "us", "amount_usd": -25.0, "order_ts": "2026-12-01T10:10:00Z"},  # Invalid for expectation drop/quarantine
    {"order_id": "O-104", "customer_id": None, "region": "eu", "amount_usd": 150.0, "order_ts": "2026-12-01T10:15:00Z"},    # Invalid null customer_id
    {"order_id": "O-105", "customer_id": "C-01", "region": "us", "amount_usd": 610.0, "order_ts": "2026-12-01T10:20:00Z"},
    {"order_id": "O-106", "customer_id": "C-04", "region": "apac", "amount_usd": 310.0, "order_ts": "2026-12-01T10:25:00Z"},
]
dbutils.fs.put(f"{base_vol}/orders/batch_001.json", "\n".join(json.dumps(r) for r in orders), overwrite=True)

# 2. Customer CDC stream (out-of-order sequence + soft delete)
cdc_events = [
    {"customer_id": "C-01", "name": "Alice", "city": "Paris", "tier": "Starter", "operation": "INSERT", "sequence_num": 1},
    {"customer_id": "C-02", "name": "Bob", "city": "Berlin", "tier": "Pro", "operation": "INSERT", "sequence_num": 2},
    {"customer_id": "C-03", "name": "Carla", "city": "Austin", "tier": "Pro", "operation": "INSERT", "sequence_num": 3},
    {"customer_id": "C-01", "name": "Alice", "city": "London", "tier": "Enterprise", "operation": "UPDATE", "sequence_num": 5},
    # Out-of-order older update (sequence_num=4 < 5): AUTO CDC resolves by sequence_num!
    {"customer_id": "C-01", "name": "Alice", "city": "Lyon", "tier": "Pro", "operation": "UPDATE", "sequence_num": 4},
    {"customer_id": "C-02", "name": "Bob", "city": "Berlin", "tier": "Pro", "operation": "DELETE", "sequence_num": 6},
]
dbutils.fs.put(f"{base_vol}/customers_cdc/cdc_001.json", "\n".join(json.dumps(r) for r in cdc_events), overwrite=True)

# 3. Multi-region telemetry + one-time historical backfill (Append Flows & Sinks demo)
us_events = [
    {"event_id": "E-US-1", "region": "us", "device_id": "D-11", "latency_ms": 42, "event_ts": "2026-12-05T08:00:00Z"},
    {"event_id": "E-US-2", "region": "us", "device_id": "D-12", "latency_ms": 185, "event_ts": "2026-12-05T08:01:00Z"},
]
eu_events = [
    {"event_id": "E-EU-1", "region": "eu", "device_id": "D-21", "latency_ms": 38, "event_ts": "2026-12-05T08:00:30Z"},
    {"event_id": "E-EU-2", "region": "eu", "device_id": "D-22", "latency_ms": 260, "event_ts": "2026-12-05T08:02:00Z"},
]
backfill_events = [
    {"event_id": "E-HIST-1", "region": "us", "device_id": "D-01", "latency_ms": 55, "event_ts": "2026-11-01T00:00:00Z"},
    {"event_id": "E-HIST-2", "region": "eu", "device_id": "D-02", "latency_ms": 61, "event_ts": "2026-11-02T00:00:00Z"},
]
dbutils.fs.put(f"{base_vol}/telemetry_us/us_001.json", "\n".join(json.dumps(r) for r in us_events), overwrite=True)
dbutils.fs.put(f"{base_vol}/telemetry_eu/eu_001.json", "\n".join(json.dumps(r) for r in eu_events), overwrite=True)
dbutils.fs.put(f"{base_vol}/telemetry_backfill/hist_001.json", "\n".join(json.dumps(r) for r in backfill_events), overwrite=True)

# 4. External target Delta table for dp.create_sink("high_latency_delta_sink", "delta", {"tableName": ...})
sink_fq = f"`{CATALOG}`.`{SCHEMA}`.high_latency_alerts_sink"
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {sink_fq} (
  event_id STRING,
  region STRING,
  device_id STRING,
  latency_ms BIGINT,
  event_ts STRING
) USING DELTA
""")

print(f"Seeded all LDP sample datasets under {base_vol} and initialized {sink_fq}.")
