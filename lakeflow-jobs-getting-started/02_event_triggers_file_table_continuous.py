# Databricks notebook source
# DBTITLE 1,02 — Event-Driven Lakeflow Job Triggers: File Arrival, Table Update, Cron & Continuous
# MAGIC %md
# MAGIC # 02 · Event-Driven Lakeflow Job Triggers: File Arrival, Table Update, Cron & Continuous
# MAGIC
# MAGIC **Why It's Useful:** Stop running wasteful cron schedules that guess when upstream data lands. **File Arrival** triggers fire automatically when new files drop in a Unity Catalog Volume or External Location (with built-in debounce & cooldown), **Table Update** triggers fire when upstream Unity Catalog tables commit new transactions (`ANY_UPDATED` or `ALL_UPDATED`), and **Continuous** jobs keep low-latency streams alive with automatic exponential backoff.
# MAGIC
# MAGIC ```
# MAGIC UC Volume (landing_orders/*.json) ──► File Arrival Trigger (wait_after_last_change_seconds: 60)
# MAGIC                                            │
# MAGIC                                            ▼
# MAGIC                                    MERGE INTO bronze_orders_arrivals
# MAGIC                                            │
# MAGIC                                            ▼
# MAGIC                                   Table Update Trigger (ANY_UPDATED / ALL_UPDATED)
# MAGIC                                            │
# MAGIC                                            ▼
# MAGIC                                    Gold Revenue Refresh
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Automating jobs with triggers](https://docs.databricks.com/aws/en/jobs/triggers)
# MAGIC - [Trigger jobs when new files arrive](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers)
# MAGIC - [Announcing Table Update Triggers in Lakeflow Jobs (Blog)](https://www.databricks.com/blog/announcing-table-update-triggers-lakeflow-jobs)

# COMMAND ----------

import json
import re
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

vol_path = f"/Volumes/{CATALOG}/{SCHEMA}/landing_orders"
arrivals_fq = f"`{CATALOG}`.`{SCHEMA}`.bronze_orders_arrivals"
gold_fq = f"`{CATALOG}`.`{SCHEMA}`.gold_orders_by_region"

# COMMAND ----------

# DBTITLE 1,Step 1 — Drop a New Timestamped File (Simulating a Live File Arrival Event)
# MAGIC %md
# MAGIC ### Step 1: Land a Fresh File in the Unity Catalog Volume
# MAGIC Note: Overwriting an existing filename does not fire a File Arrival trigger — always land uniquely named files (e.g., timestamped batch IDs).

# COMMAND ----------

ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
new_file = f"{vol_path}/orders_arrival_{ts_tag}.json"
batch_rows = [
    {"order_id": f"ORD-{ts_tag}-A", "region": "eu", "sku": "SKU-101", "product_name": "Serverless Compute Pack", "quantity": 2, "amount_usd": 498.0, "order_status": "PAID", "order_ts": datetime.now(timezone.utc).isoformat()},
    {"order_id": f"ORD-{ts_tag}-B", "region": "us", "sku": "SKU-303", "product_name": "Real-Time Streaming Tier", "quantity": 1, "amount_usd": 349.0, "order_status": "PAID", "order_ts": datetime.now(timezone.utc).isoformat()},
]
dbutils.fs.put(new_file, "\n".join(json.dumps(r) for r in batch_rows), overwrite=True)
print(f"Landed new arrival file: {new_file}")

# COMMAND ----------

# DBTITLE 1,Step 2 — Idempotent Ingestion from Landing Volume (Fired by File Arrival Trigger)
# MAGIC %md
# MAGIC ### Step 2: Ingest Arrived JSON Files Idempotently into Delta (`MERGE INTO`)
# MAGIC Using `read_files(...)` + `MERGE INTO` guarantees zero duplicate orders even if multiple files land during the debounce window (`wait_after_last_change_seconds`).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {arrivals_fq} (
  order_id STRING,
  region STRING,
  sku STRING,
  product_name STRING,
  quantity BIGINT,
  amount_usd DOUBLE,
  order_status STRING,
  order_ts STRING,
  source_file STRING,
  ingested_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
MERGE INTO {arrivals_fq} AS tgt
USING (
  SELECT
    order_id, region, sku, product_name, quantity, amount_usd, order_status, order_ts,
    _metadata.file_path AS source_file,
    CURRENT_TIMESTAMP() AS ingested_at
  FROM read_files('{vol_path}', format => 'json')
) AS src
ON tgt.order_id = src.order_id
WHEN NOT MATCHED THEN INSERT *
""")

cnt = spark.table(arrivals_fq).count()
assert cnt >= 6, f"Expected >= 6 arrived orders, got {cnt}"
print(f"Idempotent ingestion complete: {arrivals_fq} now holds {cnt} unique orders.")
display(spark.sql(f"SELECT * FROM {arrivals_fq} ORDER BY ingested_at DESC LIMIT 10"))

# COMMAND ----------

# DBTITLE 1,Step 3 — Downstream Aggregation (Fired by Table Update Trigger)
# MAGIC %md
# MAGIC ### Step 3: Downstream Gold Table Triggered Automatically on `bronze_orders_arrivals` Commit
# MAGIC A second Lakeflow Job attached to a **Table Update Trigger** (`condition: ANY_UPDATED` or `ALL_UPDATED`) runs automatically the instant Step 2 commits to Unity Catalog.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gold_fq} AS
SELECT
  region,
  COUNT(*) AS arrived_orders,
  ROUND(SUM(amount_usd), 2) AS total_arrived_usd,
  MAX(ingested_at) AS last_updated_at
FROM {arrivals_fq}
GROUP BY region
ORDER BY total_arrived_usd DESC
""")
display(spark.table(gold_fq))

# COMMAND ----------

# DBTITLE 1,Step 4 — Verified Trigger Configuration Reference (Cron, Continuous, File Arrival & Table Update)
trigger_patterns = {
    "quartz_cron_schedule": {
        "schedule": {
            "quartz_cron_expression": "0 0 8 * * ?",
            "timezone_id": "Europe/Paris",
            "pause_status": "UNPAUSED",
        }
    },
    "continuous_job": {
        "continuous": {
            "pause_status": "UNPAUSED",
            "task_retry_mode": "ON_FAILURE",
        }
    },
    "file_arrival_ui_and_api": {
        "url": f"/Volumes/{CATALOG}/{SCHEMA}/landing_orders/",
        "min_time_between_triggers_seconds": 900,
        "wait_after_last_change_seconds": 60,
    },
    "table_update_trigger": {
        "table_names": [f"{CATALOG}.{SCHEMA}.bronze_orders_arrivals"],
        "condition": "ANY_UPDATED",
    },
}
print(json.dumps(trigger_patterns, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - **File Arrival** replaces cron polling with debounce (`wait_after_last_change_seconds`) and cooldown (`min_time_between_triggers_seconds`) on Unity Catalog Volumes or External Locations.
# MAGIC - **Table Update** chains downstream jobs directly to upstream Unity Catalog table commits (`ANY_UPDATED` / `ALL_UPDATED`).
# MAGIC - **Quartz Cron** uses 6 fields (seconds first, e.g. `0 0 8 * * ?`), while **Continuous** jobs keep streaming tasks running with `task_retry_mode: ON_FAILURE`.
