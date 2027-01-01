# Databricks notebook source
# MAGIC %md
# MAGIC # 15 · From Getting Started to Production: 8 MB Task-Value Manifests
# MAGIC
# MAGIC **Problem → Solution:** Passing a structured batch plan between tasks previously meant staging
# MAGIC temporary JSON files in Unity Catalog Volumes or object storage, coordinating file paths, and
# MAGIC cleaning up scratch artifacts. Publish the JSON directly with `dbutils.jobs.taskValues.set()`
# MAGIC and retrieve it in a downstream Python notebook with `get()`; keep only compact control values
# MAGIC in task parameters. Runtime 19+ classic compute and Serverless environment version 6+ support
# MAGIC task values up to **8 MB**. This demo transfers approximately 1.0–1.5 MB of order-routing metadata.
# MAGIC
# MAGIC ```text
# MAGIC 00 setup_sample_data -> raw_orders (Delta)
# MAGIC                              |
# MAGIC 03 parameters_and_task_values_demo
# MAGIC    | set(batch_routing_manifest)        | compact dynamic references
# MAGIC    | structured JSON, no staging file  | batch_id / bytes / SHA-256
# MAGIC    +--------------------------+--------+
# MAGIC                               v
# MAGIC 15 consume_8mb_task_values_demo -> get() -> checksum + reconciliation
# MAGIC                               |
# MAGIC              +----------------+------------------+
# MAGIC              v                                   v
# MAGIC task_value_routed_partitions          task_value_manifest_audit
# MAGIC       (Delta summaries)                   (Delta transfer audit)
# MAGIC ```
# MAGIC
# MAGIC **Official documentation:** [Task values](https://docs.databricks.com/aws/en/jobs/task-values) ·
# MAGIC [Dynamic value references](https://docs.databricks.com/aws/en/jobs/dynamic-value-references) ·
# MAGIC [Serverless environments](https://docs.databricks.com/aws/en/compute/serverless/dependencies).
# MAGIC
# MAGIC ### Configure the demonstration
# MAGIC Run setup notebook `00` first. The focused job wires these widgets automatically. Interactive
# MAGIC execution builds a deterministic development manifest from the same synthetic `raw_orders` table;
# MAGIC it exercises the consumer without pretending that an interactive run transferred a task value.
# MAGIC SQL identifiers are validated before constructing any fully qualified table name.

# COMMAND ----------

import hashlib
import json
import re

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo", "Catalog")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema")
dbutils.widgets.text("upstream_task_key", "parameters_and_task_values_demo", "Producer task key")
dbutils.widgets.text("batch_id", "interactive_batch", "Compact dynamic reference: batch_id")
dbutils.widgets.text("expected_manifest_bytes", "0", "Compact dynamic reference: manifest_bytes")
dbutils.widgets.text("expected_sha256", "", "Compact dynamic reference: manifest_sha256")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
UPSTREAM_TASK_KEY = dbutils.widgets.get("upstream_task_key").strip()
BATCH_ID = dbutils.widgets.get("batch_id").strip()
EXPECTED_MANIFEST_BYTES = int(dbutils.widgets.get("expected_manifest_bytes").strip())
EXPECTED_SHA256 = dbutils.widgets.get("expected_sha256").strip()
for identifier_name, identifier_value in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"^[A-Za-z_][A-Za-z0-9_]*$", identifier_value):
        raise ValueError(f"Invalid SQL identifier for {identifier_name}")
assert UPSTREAM_TASK_KEY, "Configure the producer task key."
assert EXPECTED_MANIFEST_BYTES >= 0
if EXPECTED_SHA256:
    assert re.fullmatch(r"[0-9a-f]{64}", EXPECTED_SHA256), "Expected a SHA-256 hex digest."

orders_fq = f"`{CATALOG}`.`{SCHEMA}`.raw_orders"
partitions_fq = f"`{CATALOG}`.`{SCHEMA}`.task_value_routed_partitions"
audit_fq = f"`{CATALOG}`.`{SCHEMA}`.task_value_manifest_audit"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: Inspect Compact Dynamic Value References
# MAGIC The orchestrator resolves these strings into notebook parameters before execution:
# MAGIC
# MAGIC | Widget | Dynamic reference |
# MAGIC |---|---|
# MAGIC | `batch_id` | `{{tasks.parameters_and_task_values_demo.values.batch_id}}` |
# MAGIC | `expected_manifest_bytes` | `{{tasks.parameters_and_task_values_demo.values.manifest_bytes}}` |
# MAGIC | `expected_sha256` | `{{tasks.parameters_and_task_values_demo.values.manifest_sha256}}` |
# MAGIC
# MAGIC Dynamic references work across task types: use them for compact identifiers, checksums, and
# MAGIC counts. Read the full multi-megabyte JSON with Python `taskValues.get()` instead of embedding
# MAGIC it in a task parameter. The byte count describes `json.dumps(manifest).encode("utf-8")`.

# COMMAND ----------

display(spark.createDataFrame(
    [(BATCH_ID, UPSTREAM_TASK_KEY, EXPECTED_MANIFEST_BYTES, EXPECTED_SHA256)],
    "batch_id STRING, upstream_task_key STRING, expected_manifest_bytes LONG, expected_sha256 STRING",
))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Retrieve and Verify the Full Structured Manifest
# MAGIC Use `debugValue` only for interactive development; omit `default` so renamed task keys and
# MAGIC missing values fail loudly in production. The development fallback contains genuine per-order
# MAGIC routing metadata, not random padding. A scheduled job always reads the producer's actual value.
# MAGIC Sort entries by partition key, serialize object keys canonically, and recompute SHA-256 before
# MAGIC writing any downstream data. Also verify the compact byte-count and batch-ID references.
# MAGIC Inspect the producer's published values in **Task run details → Output**.

# COMMAND ----------

fallback_entries = []
for order in spark.table(orders_fq).orderBy("order_id").collect():
    partition_date = order["order_ts"].strftime("%Y-%m-%d")
    for route_name in ["order_ledger", "inventory_reservation", "quality_monitoring"]:
        fallback_entries.append({
            "routing_partition_key": f"{order['region']}/{partition_date}/{route_name}/{order['order_id']}",
            "order_id": order["order_id"],
            "region": order["region"],
            "partition_date": partition_date,
            "route_name": route_name,
            "amount_usd": float(order["amount_usd"]),
            "dq_status": "accepted" if order["amount_usd"] > 0 else "quarantine",
            "contributes_to_totals": route_name == "order_ledger",
        })
fallback_entries.sort(key=lambda entry: entry["routing_partition_key"])
fallback_manifest = {
    "batch_id": BATCH_ID,
    "schema_version": "1.0",
    "source_table": orders_fq,
    "regional_policies": {
        region: {"warehouse": f"{region}_fulfillment_hub", "invalid_order_action": "quarantine"}
        for region in ["us", "eu", "apac"]
    },
    "routing_entries": fallback_entries,
    "manifest_sha256": hashlib.sha256(json.dumps(
        fallback_entries, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")).hexdigest(),
}
manifest = dbutils.jobs.taskValues.get(
    taskKey=UPSTREAM_TASK_KEY, key="batch_routing_manifest", debugValue=fallback_manifest
)
assert manifest["schema_version"] == "1.0"
assert manifest["batch_id"] == BATCH_ID, "Batch reference does not match the producer."
assert manifest["source_table"] == orders_fq
assert set(manifest["regional_policies"]) == {"us", "eu", "apac"}
actual_bytes = len(json.dumps(manifest).encode("utf-8"))
legacy_size_multiple = actual_bytes / 49_344
canonical_entries = sorted(manifest["routing_entries"], key=lambda entry: entry["routing_partition_key"])
actual_sha256 = hashlib.sha256(json.dumps(
    canonical_entries, sort_keys=True, separators=(",", ":"), ensure_ascii=False
).encode("utf-8")).hexdigest()
assert actual_sha256 == manifest["manifest_sha256"], "Manifest routing checksum mismatch."
if EXPECTED_SHA256 != "":
    assert actual_sha256 == EXPECTED_SHA256, "Compact checksum reference mismatch."
if EXPECTED_MANIFEST_BYTES > 0:
    assert actual_bytes == EXPECTED_MANIFEST_BYTES, "UTF-8 byte count mismatch."
assert 49_344 < actual_bytes <= 8 * 1024 * 1024
partition_keys = [entry["routing_partition_key"] for entry in canonical_entries]
assert len(partition_keys) == len(set(partition_keys)), "Duplicate routing partition keys."
print(json.dumps({
    "batch_id": BATCH_ID, "actual_bytes": actual_bytes,
    "legacy_size_multiple": round(legacy_size_multiple, 2),
    "routing_partitions": len(canonical_entries), "sha256": actual_sha256,
}, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Explode Routing Entries, Materialize Delta, and Reconcile
# MAGIC Parse one JSON manifest with an explicit schema and `explode` its `routing_entries` array.
# MAGIC Each source order has multiple routes, so count orders and revenue only on `order_ledger`.
# MAGIC Keep accepted and quarantined amounts in reconciliation: DQ routing must not silently lose money.
# MAGIC Persist the latest batch's partition summaries, then compare every region to `raw_orders`.
# MAGIC Run the focused demo sequentially so the producer and consumer share the same source snapshot.

# COMMAND ----------

manifest_schema = """
    routing_entries ARRAY<STRUCT<
        routing_partition_key: STRING, order_id: STRING, region: STRING,
        partition_date: STRING, route_name: STRING, amount_usd: DOUBLE,
        dq_status: STRING, contributes_to_totals: BOOLEAN
    >>
"""
manifest_frame = spark.createDataFrame([(json.dumps(manifest),)], "payload STRING")
routed = (
    manifest_frame.select(F.from_json("payload", manifest_schema).alias("manifest"))
    .select(F.explode("manifest.routing_entries").alias("route"))
    .select("route.*")
)
summaries = (
    routed.groupBy("region", "partition_date", "route_name", "dq_status")
    .agg(
        F.count("*").alias("routing_records"),
        F.sum(F.when(F.col("contributes_to_totals"), 1).otherwise(0)).alias("order_count"),
        F.sum(F.when(
            F.col("contributes_to_totals"), F.col("amount_usd").cast("decimal(18,2)")
        ).otherwise(F.lit(0).cast("decimal(18,2)"))).alias("revenue_usd"),
    )
    .withColumn("batch_id", F.lit(BATCH_ID))
)
summaries.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(partitions_fq)
regional_actual = spark.table(partitions_fq).groupBy("region").agg(
    F.sum("order_count").alias("order_count"), F.sum("revenue_usd").alias("revenue_usd")
)
regional_expected = spark.table(orders_fq).groupBy("region").agg(
    F.count("*").alias("order_count"),
    F.sum(F.col("amount_usd").cast("decimal(18,2)")).alias("revenue_usd"),
)
assert regional_actual.exceptAll(regional_expected).count() == 0, "Unexpected regional totals."
assert regional_expected.exceptAll(regional_actual).count() == 0, "Missing regional totals."
display(regional_actual.orderBy("region"))
display(spark.table(partitions_fq).orderBy("region", "partition_date", "route_name", "dq_status"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Record the Transfer Audit and Inspect Delta Metadata
# MAGIC Append one audit row per successful verification with bytes, digest, routing cardinality, and
# MAGIC source/producer identity. The append-only transfer audit records reruns; the partition table holds
# MAGIC the latest batch. Inspect Delta commit history and physical table details without staging JSON.

# COMMAND ----------

audit_row = spark.createDataFrame([(
    BATCH_ID, UPSTREAM_TASK_KEY, orders_fq, actual_bytes, actual_sha256,
    len(canonical_entries), float(legacy_size_multiple), EXPECTED_MANIFEST_BYTES,
    EXPECTED_SHA256, "VERIFIED",
)], """batch_id STRING, upstream_task_key STRING, source_table STRING,
    manifest_bytes LONG, manifest_sha256 STRING, routing_partition_count LONG,
    legacy_size_multiple DOUBLE, expected_manifest_bytes LONG,
    expected_sha256 STRING, verification_status STRING""").withColumn("recorded_at", F.current_timestamp())
audit_row.write.format("delta").mode("append").saveAsTable(audit_fq)
display(spark.table(audit_fq).orderBy(F.desc("recorded_at")).limit(10))
for table_name in [partitions_fq, audit_fq]:
    display(spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 5"))
    table_detail = spark.sql(f"DESCRIBE DETAIL {table_name}")
    display(table_detail.select("format", "numFiles", "sizeInBytes", "lastModified"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5: Production Observability and a Reproducible Serverless Environment
# MAGIC Aggregate recent job-run timeline slices to monitor execution duration and outcomes. This
# MAGIC optional system-table query is isolated with `try/except`; transfer verification remains mandatory.
# MAGIC In production, join these run identifiers to your orchestration telemetry and batch audit.
# MAGIC
# MAGIC The bundle pins **both the producer and consumer** to Serverless environment version 6:
# MAGIC ```yaml
# MAGIC resources:
# MAGIC   jobs:
# MAGIC     manifest_handoff:
# MAGIC       name: manifest-handoff
# MAGIC       performance_target: STANDARD
# MAGIC       environments:
# MAGIC         - environment_key: serverless_v6
# MAGIC           spec:
# MAGIC             environment_version: "6"
# MAGIC       tasks:
# MAGIC         - task_key: parameters_and_task_values_demo
# MAGIC           environment_key: serverless_v6
# MAGIC           notebook_task:
# MAGIC             notebook_path: ../03_job_parameters_and_task_values.py
# MAGIC             base_parameters:
# MAGIC               upstream_task_key: ""
# MAGIC         - task_key: consume_8mb_task_values_demo
# MAGIC           environment_key: serverless_v6
# MAGIC           depends_on:
# MAGIC             - task_key: parameters_and_task_values_demo
# MAGIC           notebook_task:
# MAGIC             notebook_path: ../15_large_8mb_task_values_manifests.py
# MAGIC             base_parameters:
# MAGIC               batch_id: "{{tasks.parameters_and_task_values_demo.values.batch_id}}"
# MAGIC               expected_manifest_bytes: "{{tasks.parameters_and_task_values_demo.values.manifest_bytes}}"
# MAGIC               expected_sha256: "{{tasks.parameters_and_task_values_demo.values.manifest_sha256}}"
# MAGIC ```
# MAGIC The deployable focused job also runs setup first and passes the catalog/schema to every task.

# COMMAND ----------

try:
    display(spark.sql("""
        SELECT job_id, run_id, result_state,
               MIN(period_start_time) AS started_at,
               MAX(period_end_time) AS ended_at,
               SUM(TIMESTAMPDIFF(SECOND, period_start_time, period_end_time)) AS duration_seconds
        FROM system.lakeflow.job_run_timeline
        WHERE period_start_time >= CURRENT_TIMESTAMP() - INTERVAL 7 DAYS
        GROUP BY job_id, run_id, result_state
        ORDER BY started_at DESC
        LIMIT 20
    """))
except Exception as observability_error:
    print(f"Optional system-table inspection skipped ({type(observability_error).__name__}); transfer checks continue.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6: Deterministic End-to-End Verification
# MAGIC Assert the actual JSON byte size, checksum identity, unique partition keys, reconciled source
# MAGIC totals, and persisted rows in both Delta outputs. These checks fail the task on broken wiring
# MAGIC or altered data rather than logging a misleading success message.

# COMMAND ----------

assert actual_bytes > 49_344
assert actual_bytes <= 8 * 1024 * 1024
assert actual_sha256 == manifest["manifest_sha256"]
if EXPECTED_SHA256 != "":
    assert actual_sha256 == EXPECTED_SHA256
assert len(partition_keys) - len(set(partition_keys)) == 0
assert routed.count() == len(canonical_entries)
assert regional_actual.exceptAll(regional_expected).count() == 0
assert regional_expected.exceptAll(regional_actual).count() == 0
assert spark.table(partitions_fq).where(F.col("batch_id") == BATCH_ID).count() > 0
assert spark.table(audit_fq).where(
    (F.col("batch_id") == BATCH_ID) & (F.col("manifest_sha256") == actual_sha256)
).count() > 0
print(f"VERIFIED: {actual_bytes:,} UTF-8 bytes, {legacy_size_multiple:.2f}x legacy size, "
      f"{len(partition_keys):,} unique routing keys, exact SHA-256, reconciled Delta outputs.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC 1. Replace temporary inter-task JSON staging files with a structured task value on Runtime 19+ or Serverless v6+.
# MAGIC 2. Route compact controls with dynamic references; retrieve the full manifest in Python with `get()`.
# MAGIC 3. Use `debugValue` for interactive work and omit `default` so production dependency mistakes fail loudly.
# MAGIC 4. Measure UTF-8 bytes, verify canonical SHA-256, and reconcile unique routing partitions against source totals.
# MAGIC 5. Persist business summaries and transfer audits in Delta; inspect Task run details → Output and Delta history.
# MAGIC
# MAGIC **Cleanup:** run `99_cleanup.py` or `databricks bundle run cleanup_demo -t dev` after inspection.
# MAGIC Set `drop_schema=false` in the cleanup notebook to retain the schema and volumes.
