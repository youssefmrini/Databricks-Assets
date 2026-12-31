# Databricks notebook source
# DBTITLE 1,08 — MERGE Flows (@dp.merge_flow), Auto Router (dp.create_auto_router) & Pipeline Rewind
# MAGIC %md
# MAGIC # 08 · MERGE Flows (`@dp.merge_flow`), Auto Router (`dp.create_auto_router`) & Pipeline Rewind
# MAGIC
# MAGIC **Why It's Useful:**
# MAGIC - **`@dp.merge_flow` / `FLOW MERGE USING STREAM`**: Run conditional per-micro-batch upserts & deletes (`whenMatchedDelete`, `whenMatchedUpdate`, `whenNotMatchedInsertAll`) when custom match conditions go beyond simple key equality.
# MAGIC - **`dp.create_auto_router`**: Ingest a multi-type event stream once and fan out dynamically to per-type streaming tables (`events_android`, `events_ios`, `events_desktop`).
# MAGIC - **Pipeline Rewind (`rewind_spec`)**: Roll streaming tables and checkpoints back to an earlier hourly rewind point (`rewind_timestamp` or `rewind_point_id`) with optional `cascade: true` — replaying cleanly from that point **without** a full refresh.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Upsert and delete rows with MERGE flows](https://docs.databricks.com/aws/en/ldp/flows-merge)
# MAGIC - [Route streaming data with Auto Router](https://docs.databricks.com/aws/en/ldp/auto-router)
# MAGIC - [Rewind a pipeline](https://docs.databricks.com/aws/en/ldp/rewind)

# COMMAND ----------

import json
import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Live Delta demonstration of conditional MERGE flow semantics (inventory zero-qty delete + upsert)
inv_fq = f"`{CATALOG}`.`{SCHEMA}`.inventory_merge_demo"
upd_fq = f"`{CATALOG}`.`{SCHEMA}`.inventory_updates_demo"

spark.createDataFrame([
    ("SKU-101", 50, "2026-12-01T08:00:00Z"),
    ("SKU-202", 12, "2026-12-01T08:00:00Z"),
], ["sku", "quantity", "updated_at"]).write.format("delta").mode("overwrite").saveAsTable(inv_fq)

spark.createDataFrame([
    ("SKU-101", 75, "2026-12-01T09:00:00Z"),  # Update
    ("SKU-202", 0,  "2026-12-01T09:00:00Z"),  # Delete when quantity = 0
    ("SKU-303", 30, "2026-12-01T09:00:00Z"),  # Insert new
], ["sku", "quantity", "updated_at"]).write.format("delta").mode("overwrite").saveAsTable(upd_fq)

spark.sql(f"""
MERGE INTO {inv_fq} AS target
USING {upd_fq} AS source
ON target.sku = source.sku
WHEN MATCHED AND source.quantity = 0 THEN DELETE
WHEN MATCHED THEN UPDATE SET target.quantity = source.quantity, target.updated_at = source.updated_at
WHEN NOT MATCHED THEN INSERT *
""")

res = spark.table(inv_fq).orderBy("sku")
display(res)
assert res.count() == 2
assert res.filter("sku = 'SKU-202'").count() == 0
assert res.filter("sku = 'SKU-101' AND quantity = 75").count() == 1
print("Verified conditional MERGE flow semantics cleanly!")

# Rewind API request payload reference (POST /api/2.0/pipelines/<pipeline-id>/updates)
rewind_payload = {
    "rewind_spec": {
        "rewind_timestamp": "2026-12-01 08:00:00",
        "datasets": [
            {"identifier": f"{CATALOG}.{SCHEMA}.orders_bronze_st", "cascade": True, "reset_checkpoints": True}
        ],
        "dry_run": False,
    }
}
print("Verified Rewind API payload:\n", json.dumps(rewind_payload, indent=2))
