# Databricks notebook source
# DBTITLE 1,03 — Job Parameters, dbutils.jobs.taskValues & Dynamic Value References
# MAGIC %md
# MAGIC # 03 · Job Parameters, `dbutils.jobs.taskValues` & Dynamic Value References
# MAGIC
# MAGIC **Why It's Useful:** Eliminate hardcoded dates, environment names, and scratch state tables between tasks. Pass job-level inputs via **`{{job.parameters.<name>}}`**, inject runtime metadata with **`{{job.id}}`**, **`{{job.run_id}}`**, and **`{{job.start_time.iso_date}}`**, and pass computed high-watermarks or row counts between tasks using **`dbutils.jobs.taskValues`** and **`{{tasks.<task_name>.values.<value_name>}}`**.
# MAGIC
# MAGIC ```
# MAGIC Job Parameters (run_date, min_order_usd) + {{job.run_id}}
# MAGIC        │
# MAGIC        ▼
# MAGIC Task A: compute_watermark ──► dbutils.jobs.taskValues.set("high_watermark_ts", ...)
# MAGIC        │
# MAGIC        ▼ ({{tasks.compute_watermark.values.high_watermark_ts}})
# MAGIC Task B: incremental_slice ──► dbutils.jobs.taskValues.get(taskKey=..., key=..., debugValue=...)
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Configure job parameters](https://docs.databricks.com/aws/en/jobs/parameters)
# MAGIC - [Share information between tasks using task values](https://docs.databricks.com/aws/en/jobs/task-values)
# MAGIC - [Dynamic value references](https://docs.databricks.com/aws/en/jobs/dynamic-value-references)

# COMMAND ----------

import hashlib
import json
import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
dbutils.widgets.text("run_id", "interactive_dev_run", "Injected via {{job.run_id}}")
dbutils.widgets.text("run_date", "2026-12-05", "Injected via {{job.start_time.iso_date}}")
dbutils.widgets.text("min_order_usd", "250", "Job Parameter {{job.parameters.min_order_usd}}")
dbutils.widgets.text("upstream_task_key", "", "Optional upstream quality task")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
RUN_ID = dbutils.widgets.get("run_id").strip()
RUN_DATE = dbutils.widgets.get("run_date").strip()
MIN_ORDER_USD = float(dbutils.widgets.get("min_order_usd").strip())
UPSTREAM_TASK_KEY = dbutils.widgets.get("upstream_task_key").strip()

for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

orders_fq = f"`{CATALOG}`.`{SCHEMA}`.raw_orders"
audit_fq = f"`{CATALOG}`.`{SCHEMA}`.parameterized_run_audit"

# COMMAND ----------

# DBTITLE 1,Step 1 — Upstream Task: Compute High-Watermark & Emit Task Values
# MAGIC %md
# MAGIC ### Step 1: Publish Runtime Values via `dbutils.jobs.taskValues.set`
# MAGIC Compute the exact high-value order count and latest order timestamp for the requested threshold (`min_order_usd`) and publish them for any downstream task in the DAG.

# COMMAND ----------

stats = spark.sql(f"""
SELECT
  COUNT(*) AS matching_orders,
  ROUND(SUM(amount_usd), 2) AS matching_revenue_usd,
  CAST(MAX(order_ts) AS STRING) AS high_watermark_ts
FROM {orders_fq}
WHERE amount_usd >= {MIN_ORDER_USD}
""").collect()[0]

dbutils.jobs.taskValues.set(key="matching_orders", value=int(stats["matching_orders"]))
dbutils.jobs.taskValues.set(key="matching_revenue_usd", value=float(stats["matching_revenue_usd"]))
dbutils.jobs.taskValues.set(key="high_watermark_ts", value=str(stats["high_watermark_ts"]))

print(
    f"Published taskValues -> matching_orders={stats['matching_orders']}, "
    f"matching_revenue_usd={stats['matching_revenue_usd']}, "
    f"high_watermark_ts={stats['high_watermark_ts']}"
)

# COMMAND ----------

# DBTITLE 1,Step 2 — Downstream Task: Read Task Values Safely with debugValue (Not default)
# MAGIC %md
# MAGIC ### Step 2: Consume Upstream Values via `dbutils.jobs.taskValues.get(..., debugValue=...)`
# MAGIC **Best Practice (Official Docs):** Pass `debugValue` for interactive notebook runs instead of `default` so missing upstream keys fail loudly in production jobs rather than silently masking broken dependencies.

# COMMAND ----------

if UPSTREAM_TASK_KEY != "":
    upstream_invalid = dbutils.jobs.taskValues.get(
        taskKey=UPSTREAM_TASK_KEY, key="invalid_orders", debugValue=0
    )
    print(f"Upstream quality signal: invalid_orders = {upstream_invalid}")
else:
    print("Standalone producer: no upstream quality task configured.")

upstream_count = int(stats["matching_orders"])
upstream_watermark = str(stats["high_watermark_ts"])

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {audit_fq} (
  job_run_id STRING,
  run_date STRING,
  min_order_usd DOUBLE,
  matching_orders BIGINT,
  high_watermark_ts STRING,
  recorded_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
INSERT INTO {audit_fq}
VALUES (:run_id, :run_date, :minimum, :matching_orders, :watermark, CURRENT_TIMESTAMP())
""", args={
    "run_id": RUN_ID,
    "run_date": RUN_DATE,
    "minimum": MIN_ORDER_USD,
    "matching_orders": upstream_count,
    "watermark": upstream_watermark,
})

display(spark.sql(f"SELECT * FROM {audit_fq} ORDER BY recorded_at DESC LIMIT 10"))
assert int(upstream_count) > 0

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Publish a Multi-Megabyte (> 49,344 bytes, up to 8 MB) Structured JSON Batch Manifest via `dbutils.jobs.taskValues.set()`
# MAGIC Expand each synthetic order into twelve distinct fulfillment, finance, and DQ routing partitions.
# MAGIC This is real routing metadata, not repeated padding: each destination has a unique partition key,
# MAGIC quality verdict, and retry policy. Only the `order_ledger` route contributes revenue and order counts,
# MAGIC preventing double counting when the consumer explodes the manifest.
# MAGIC
# MAGIC Databricks Runtime 19+ classic compute or Serverless environment version 6+ enables this handoff.
# MAGIC With the supplied 180 orders, the deterministic JSON is approximately 1.0–1.5 MB: more than 20 times
# MAGIC the previous 49,344-byte size. Hash the sorted entries using UTF-8, sorted object keys, compact
# MAGIC separators, and `ensure_ascii=False`; the consumer uses exactly the same canonicalization.
# MAGIC Publish the full JSON with `set()` and send only its compact control values through task parameters.
# MAGIC Inspect published values in **Task run details → Output**.

# COMMAND ----------

batch_id = f"orders_{RUN_DATE}_{RUN_ID}"
route_names = [
    "order_ledger", "inventory_reservation", "warehouse_pick", "packing",
    "carrier_dispatch", "delivery_tracking", "returns_readiness", "tax_reporting",
    "finance_reconciliation", "fraud_review", "quality_monitoring", "regional_analytics",
]
regional_policies = {
    region: {
        "warehouse": f"{region}_fulfillment_hub",
        "residency_region": region,
        "invalid_order_action": "quarantine",
        "currency": "USD",
    }
    for region in ["us", "eu", "apac"]
}
source_orders = spark.table(orders_fq).orderBy("order_id").collect()
assert source_orders, "Run 00_setup_sample_data.py first."
routing_entries = []
for order in source_orders:
    partition_date = order["order_ts"].strftime("%Y-%m-%d")
    for route_name in route_names:
        routing_entries.append({
            "routing_partition_key": f"{order['region']}/{partition_date}/{route_name}/{order['order_id']}",
            "order_id": order["order_id"],
            "region": order["region"],
            "partition_date": partition_date,
            "route_name": route_name,
            "destination": f"{order['region']}_fulfillment_{route_name}",
            "sku": order["sku"],
            "quantity": int(order["quantity"]),
            "amount_usd": float(order["amount_usd"]),
            "order_status": order["order_status"],
            "dq_status": "accepted" if order["amount_usd"] > 0 else "quarantine",
            "dq_checks": {
                "positive_amount": order["amount_usd"] > 0,
                "known_region": order["region"] in regional_policies,
                "positive_quantity": order["quantity"] > 0,
            },
            "retry_policy": {"attempts": 3, "backoff_seconds": 30},
            "contributes_to_totals": route_name == "order_ledger",
        })
routing_entries.sort(key=lambda entry: entry["routing_partition_key"])
manifest_sha256 = hashlib.sha256(json.dumps(
    routing_entries, sort_keys=True, separators=(",", ":"), ensure_ascii=False
).encode("utf-8")).hexdigest()
manifest = {
    "batch_id": batch_id,
    "schema_version": "1.0",
    "source_table": orders_fq,
    "regional_policies": regional_policies,
    "routing_entries": routing_entries,
    "manifest_sha256": manifest_sha256,
}
manifest_bytes = len(json.dumps(manifest).encode("utf-8"))
assert 49_344 < manifest_bytes < 8 * 1024 * 1024
assert manifest_bytes > 1_000_000, "Use the complete setup dataset for this showcase."
dbutils.jobs.taskValues.set(key="batch_routing_manifest", value=manifest)
dbutils.jobs.taskValues.set(key="batch_id", value=batch_id)
dbutils.jobs.taskValues.set(key="manifest_bytes", value=manifest_bytes)
dbutils.jobs.taskValues.set(key="manifest_sha256", value=manifest_sha256)
print(json.dumps({
    "batch_id": batch_id,
    "manifest_bytes": manifest_bytes,
    "legacy_size_multiple": round(manifest_bytes / 49_344, 2),
    "routing_partitions": len(routing_entries),
    "manifest_sha256": manifest_sha256,
}, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dynamic Value References Cheat Sheet
# MAGIC | Reference | Resolved At Run Time |
# MAGIC |---|---|
# MAGIC | `{{job.id}}` | Unique Lakeflow Job ID |
# MAGIC | `{{job.run_id}}` | Unique Job Run ID (ideal for idempotency & lineage) |
# MAGIC | `{{job.start_time.iso_date}}` | UTC run start date (`YYYY-MM-DD`) |
# MAGIC | `{{job.parameters.<name>}}` | Job-level parameter (overridable per manual run) |
# MAGIC | `{{tasks.<task_name>.values.<value_name>}}` | Value emitted by an upstream task via `dbutils.jobs.taskValues.set` |
# MAGIC | `{{workspace.id}}` | Current Databricks workspace ID |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - Keep runtime inputs in widgets and job parameters; keep derived values in task values.
# MAGIC - Publish structured JSON directly between tasks with `set()` on Runtime 19+ or Serverless v6+.
# MAGIC - Use compact dynamic references for control values and `get()` for the full manifest in notebook `15`.
# MAGIC - Supply `debugValue` for interactive development and omit `default` to expose broken production wiring.
# MAGIC - Measure UTF-8 bytes and verify a canonical SHA-256 digest; inspect values in Task run details → Output.
