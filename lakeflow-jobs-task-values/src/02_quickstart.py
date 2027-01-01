# Databricks notebook source
# MAGIC %md
# MAGIC # Quickstart: pass a 265 KB JSON manifest without staging files
# MAGIC Compares a real shipment manifest against the legacy 49,344-byte cap, then publishes it directly with `dbutils.jobs.taskValues.set()` on serverless environment version 6.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %md
# MAGIC ## Measure a real batch manifest against the 49,344-byte legacy cap
# MAGIC Assemble all 1,200 shipments in Spark SQL sorted deterministically by `shipment_id`, then prove the UTF-8 JSON exceeds the legacy 49,344-byte limit by more than 5x.

# COMMAND ----------

import hashlib, json

LEGACY_LIMIT_BYTES = 49_344

manifest_json = spark.sql("""
  SELECT to_json(sort_array(collect_list(
    named_struct('id', shipment_id, 'region', region, 'carrier', carrier,
                 'delay', delay_minutes, 'breached', sla_breached, 'notes', route_notes)
  ))) AS payload
  FROM shipment_batches
""").first()["payload"]

manifest = {"batch_id": "BATCH-2027-001", "shipments": json.loads(manifest_json)}
canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
payload_bytes = len(canonical)
digest = hashlib.sha256(canonical).hexdigest()
assert payload_bytes > LEGACY_LIMIT_BYTES, f"expected > {LEGACY_LIMIT_BYTES} bytes, got {payload_bytes}"
print(f"Manifest size: {payload_bytes:,} bytes ({payload_bytes / LEGACY_LIMIT_BYTES:.1f}x legacy 49,344-byte cap)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish the manifest directly with `dbutils.jobs.taskValues.set()`
# MAGIC On [serverless environment version 6](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/six) or DBR 19+, [task values](https://docs.databricks.com/aws/en/jobs/task-values) accept up to 8 MB of JSON. Publish a compact summary under 10,000 characters for dynamic value references alongside it.

# COMMAND ----------

summary = {
    "batch_id": manifest["batch_id"],
    "record_count": len(manifest["shipments"]),
    "breached_count": sum(1 for r in manifest["shipments"] if r["breached"]),
    "payload_bytes": payload_bytes,
    "sha256": digest,
}
assert len(json.dumps(summary)) < 10_000, "dynamic value reference summary must stay under 10,000 chars"

dbutils.jobs.taskValues.set(key="batch_manifest", value=manifest)
dbutils.jobs.taskValues.set(key="manifest_summary", value=summary)
print(f"Published batch_manifest ({payload_bytes:,} B) and manifest_summary ({len(json.dumps(summary))} chars)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Record the published digest idempotently
# MAGIC Upserts the `published` checkpoint so task retries never create duplicate audit rows.

# COMMAND ----------

spark.sql(
    """
    MERGE INTO manifest_audit AS t
    USING (SELECT 'published' AS stage, 'quickstart' AS task_key, 'batch_manifest' AS value_key,
                  :bytes AS payload_bytes, :cnt AS record_count, :sha AS sha256_digest) AS s
    ON t.stage = s.stage AND t.task_key = s.task_key AND t.value_key = s.value_key
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """,
    {"bytes": payload_bytes, "cnt": len(manifest["shipments"]), "sha": digest},
)
display(spark.sql("SELECT stage, task_key, value_key, payload_bytes, record_count, left(sha256_digest, 16) AS sha256_prefix FROM manifest_audit"))
