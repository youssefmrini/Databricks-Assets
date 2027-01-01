# Databricks notebook source
# MAGIC %md
# MAGIC # Verify: cross-task multi-MB delivery, digests, and fail-loud guards
# MAGIC Asserts every claim made in the README and notebooks. Fails red if multi-MB task values, dynamic references, or error guards break.

# COMMAND ----------

import hashlib, json, re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "lakeflow_jobs_task_values")
dbutils.widgets.text("summary_param", "")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"\w+", x) for x in (catalog, schema)), "use plain catalog and schema names"
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Assert 265 KB and 1.67 MB cross-task delivery and SHA-256 parity
# MAGIC Reads both upstream task values directly via `taskValues.get()` and verifies exact SHA-256 digests against `manifest_audit`.

# COMMAND ----------

LEGACY_CAP = 49_344

def canonical_stats(obj) -> tuple[int, str]:
    """Return canonical UTF-8 JSON byte length and SHA-256 digest."""
    raw = json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return len(raw), hashlib.sha256(raw).hexdigest()

audit = {
    (r["stage"], r["value_key"]): r
    for r in spark.sql("SELECT stage, value_key, payload_bytes, record_count, sha256_digest FROM manifest_audit").collect()
}

m_small = dbutils.jobs.taskValues.get(taskKey="quickstart", key="batch_manifest")
s_bytes, s_sha = canonical_stats(m_small)
assert s_bytes > LEGACY_CAP, f"batch_manifest must exceed legacy {LEGACY_CAP}-byte cap (got {s_bytes})"
assert s_sha == audit[("published", "batch_manifest")]["sha256_digest"], "quickstart -> verify SHA-256 mismatch"
assert audit[("received", "batch_manifest")]["sha256_digest"] == s_sha, "quickstart -> deep_dive SHA-256 mismatch"

m_large = dbutils.jobs.taskValues.get(taskKey="deep_dive", key="large_manifest")
l_bytes, l_sha = canonical_stats(m_large)
assert l_bytes > 1_500_000, f"large_manifest must exceed 1.5 MB (got {l_bytes:,} bytes)"
assert l_sha == audit[("published", "large_manifest")]["sha256_digest"], "deep_dive -> verify 1.67 MB SHA-256 mismatch"
print(f"PASS: cross-task delivery verified ({s_bytes:,} B and {l_bytes:,} B, exact SHA-256 parity)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Assert dynamic reference parity, specific error messages, and rollup accuracy
# MAGIC Confirms `{{tasks.quickstart.values.manifest_summary}}` matches, missing keys raise a key-not-found `ValueError`, > 8 MB `set()` raises a size-limit error, and `region_rollup` matches `shipment_batches`.

# COMMAND ----------

expected_count = spark.table("shipment_batches").count()
param_obj = json.loads(dbutils.widgets.get("summary_param"))
assert param_obj["sha256"] == s_sha, "dynamic value reference SHA-256 disagrees with taskValues.get()"
assert param_obj["record_count"] == expected_count, f"expected {expected_count} shipments, got {param_obj['record_count']}"

missing_msg, limit_msg = "", ""
try:
    dbutils.jobs.taskValues.get(taskKey="quickstart", key="does_not_exist_key")
except ValueError as exc:
    missing_msg = str(exc)
assert "does_not_exist_key" in missing_msg and "not" in missing_msg.lower(), f"expected key-not-found ValueError, got: {missing_msg!r}"

try:
    dbutils.jobs.taskValues.set(key="oversized_check", value="x" * (8 * 1024 * 1024 + 1024))
except Exception as exc:
    limit_msg = str(exc)
assert any(w in limit_msg.lower() for w in ("byte", "size", "limit", "8 mb", "8mb", "large", "exceed")), f"expected 8 MB size-limit error, got: {limit_msg!r}"

assert spark.table("region_rollup").count() == 4, "expected 4 region rows in region_rollup"
diff_rows = spark.sql("""
  WITH expected AS (
    SELECT region, CAST(count(*) AS INT) AS shipments, CAST(sum(CASE WHEN sla_breached THEN 1 ELSE 0 END) AS INT) AS breached
    FROM shipment_batches GROUP BY region
  )
  SELECT e.region FROM expected e FULL OUTER JOIN region_rollup r ON e.region = r.region
  WHERE e.shipments IS NULL OR r.shipments IS NULL OR e.shipments <> r.shipments OR e.breached <> r.breached
""").count()
assert diff_rows == 0, f"region_rollup disagrees with shipment_batches on {diff_rows} region(s)"
print(f"PASS: all 6 claims verified ({s_bytes:,} B, {l_bytes:,} B, dynamic ref, ValueError missing key, 8 MB limit error, 4-region rollup)")
