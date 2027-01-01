# Databricks notebook source
# DBTITLE 1,Lakeflow Jobs large JSON task-value showcase
# MAGIC %md
# MAGIC # Databricks Lakeflow Jobs Task Values — Pass Up to 8 MB JSON Between Tasks
# MAGIC **Problem → Solution:** Previously, JSON beyond 49,344 bytes required temporary
# MAGIC staging files in Volumes. Now, up to 8 MB of JSON passes natively between tasks on
# MAGIC Databricks Runtime 19+ and Serverless Environment Version 6+, keeping batch metadata
# MAGIC in the workflow while business records remain in governed Delta tables.
# MAGIC
# MAGIC ```text
# MAGIC generate_fake_data (Serverless Env v6)
# MAGIC   |
# MAGIC   +-- taskValues.set("batch_manifest", ~1.8 MB JSON)
# MAGIC   +-- compact keys: batch_id, manifest_bytes, SHA-256, shard_count, regions
# MAGIC   |
# MAGIC   v  Dynamic Value References + taskValues.get()
# MAGIC run_showcase (Serverless Env v6)
# MAGIC   |
# MAGIC   v
# MAGIC Governed Delta Gold & Audit Tables
# MAGIC ```
# MAGIC
# MAGIC Official documentation: [Task values](https://docs.databricks.com/aws/en/jobs/task-values),
# MAGIC [Dynamic Value References](https://docs.databricks.com/aws/en/jobs/dynamic-value-references),
# MAGIC [Serverless environments](https://docs.databricks.com/aws/en/compute/serverless/dependencies).
# MAGIC Run the bundled job for the full multi-MB handoff. For interactive exploration, first
# MAGIC run `01_task_values_data_generator.py` with the same catalog and schema; the consumer
# MAGIC then uses a small, table-derived `debugValue` manifest. All records are synthetic.

# COMMAND ----------
# DBTITLE 1,Step 1 — Setup, Dynamic Value References & Serverless Env v6 Check
# MAGIC %md
# MAGIC ## Step 1 — Setup, Dynamic Value References & Serverless Env v6 Check
# MAGIC The bundle pins both tasks to **Serverless Environment Version 6**. Python and Spark
# MAGIC details below are diagnostics, not a substitute for checking the job environment.
# MAGIC Compact inputs arrive as `{{job.run_id}}`, `{{tasks.generate_fake_data.values.batch_id}}`,
# MAGIC and `{{tasks.generate_fake_data.values.manifest_bytes}}`. No large JSON travels through
# MAGIC a widget. Use a dedicated demo schema: writes intentionally replace the five demo tables.

# COMMAND ----------
import hashlib
import json
import platform
import re
from datetime import datetime, timezone

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "lakeflow_jobs_task_values")
dbutils.widgets.text("job_run_id", "interactive_dev_run")
dbutils.widgets.text("upstream_batch_id", "batch-2026-12-30-01")
dbutils.widgets.text("upstream_manifest_bytes", "0")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
JOB_RUN_ID = dbutils.widgets.get("job_run_id")
UPSTREAM_BATCH_ID = dbutils.widgets.get("upstream_batch_id")
UPSTREAM_MANIFEST_BYTES = int(dbutils.widgets.get("upstream_manifest_bytes"))
IS_INTERACTIVE = JOB_RUN_ID == "interactive_dev_run"
LEGACY_BYTES = 49_344
MAX_JSON_BYTES = 8 * 1024 * 1024

for identifier in (CATALOG, SCHEMA):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier):
        raise ValueError(f"Invalid SQL identifier: {identifier!r}")
if not IS_INTERACTIVE and (not JOB_RUN_ID.isdecimal() or UPSTREAM_MANIFEST_BYTES <= 0):
    raise ValueError("Job inputs must resolve to a numeric run ID and positive manifest byte count")

NAMESPACE = f"`{CATALOG}`.`{SCHEMA}`"
spark.conf.set("spark.sql.session.timeZone", "UTC")
print(f"Python {platform.python_version()}; Spark {spark.version}; session type {type(spark).__name__}")
print(f"Execution: {'interactive debug manifest' if IS_INTERACTIVE else 'upstream job task values'}")
print("Required environment: Serverless v6+ or DBR 19+; bundled configuration: serverless_v6")
display(spark.sql("SELECT current_catalog() AS current_catalog, current_schema() AS current_schema"))

# COMMAND ----------
# DBTITLE 1,Step 2 — Retrieve & Cryptographically Verify the Multi-MB JSON Payload
# MAGIC %md
# MAGIC ## Step 2 — Retrieve & Cryptographically Verify the Multi-MB JSON Payload (`dbutils.jobs.taskValues.get`)
# MAGIC Omit `default` so missing upstream values fail loudly in jobs. `debugValue` applies
# MAGIC only outside a job and builds a realistic 60-shard manifest from the generator's
# MAGIC registry. Canonical serialization uses sorted keys and compact separators on both
# MAGIC sides; compare exact UTF-8 bytes and SHA-256 before processing. A digest verifies
# MAGIC integrity, not the identity of the producer. Interactive self-checks are explicitly
# MAGIC distinguished from upstream-verified handoffs in the audit table.

# COMMAND ----------
debug_shards = []
for registry_row in spark.table(f"{NAMESPACE}.`shard_catalog`").orderBy("shard_id").collect():
    debug_shard = registry_row.asDict()
    debug_shard["expected_gross_usd"] = str(debug_shard["expected_gross_usd"])
    debug_shard["partition_paths"] = [debug_shard["partition_key"]]
    debug_shard["routing_directives"] = [{"stage": "reconcile", "owner_team": debug_shard["owner_team"]}]
    debug_shards.append(debug_shard)
debug_manifest = {
    "manifest_version": "1.0-interactive",
    "batch_id": UPSTREAM_BATCH_ID,
    "synthetic_only": True,
    "total_order_count": sum(shard["expected_row_count"] for shard in debug_shards),
    "priority_regions": ["us-east", "eu-west", "ap-south"],
    "shards": debug_shards,
}
debug_sha256 = hashlib.sha256(
    json.dumps(debug_manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
).hexdigest()

batch_manifest = dbutils.jobs.taskValues.get(
    taskKey="generate_fake_data", key="batch_manifest", debugValue=debug_manifest
)
upstream_sha256 = dbutils.jobs.taskValues.get(
    taskKey="generate_fake_data", key="manifest_sha256", debugValue=debug_sha256
)
priority_regions = dbutils.jobs.taskValues.get(
    taskKey="generate_fake_data", key="priority_regions", debugValue=["us-east", "eu-west", "ap-south"]
)
assert isinstance(batch_manifest, dict)
manifest_json = json.dumps(batch_manifest, sort_keys=True, separators=(",", ":"))
actual_bytes = len(manifest_json.encode("utf-8"))
actual_sha256 = hashlib.sha256(manifest_json.encode("utf-8")).hexdigest()
legacy_limit_multiplier = actual_bytes / LEGACY_BYTES
assert actual_sha256 == upstream_sha256, "Manifest integrity check failed"
assert batch_manifest["batch_id"] == UPSTREAM_BATCH_ID
assert batch_manifest["synthetic_only"] is True
assert len(batch_manifest["shards"]) == 60
assert len({shard["shard_id"] for shard in batch_manifest["shards"]}) == 60
assert priority_regions == ["us-east", "eu-west", "ap-south"]
assert actual_bytes <= MAX_JSON_BYTES
if not IS_INTERACTIVE:
    assert actual_sha256 == upstream_sha256
    assert actual_bytes > 1_000_000
    assert actual_bytes == UPSTREAM_MANIFEST_BYTES
checksum_verified = not IS_INTERACTIVE and actual_sha256 == upstream_sha256
print(f"Canonical JSON: {actual_bytes:,} UTF-8 bytes; {legacy_limit_multiplier:.2f}x the legacy size")
print(f"SHA-256: {actual_sha256}; upstream-verified job handoff: {checksum_verified}")

# COMMAND ----------
# DBTITLE 1,Step 3 — Hydrate the Multi-MB Manifest & Reconcile Against Unity Catalog Delta Tables
# MAGIC %md
# MAGIC ## Step 3 — Hydrate the Multi-MB Manifest & Reconcile Against Unity Catalog Delta Tables
# MAGIC Hydrate only the manifest's typed shard metadata into Spark; profiles, samples, and
# MAGIC routing directives stay available in the dictionary. Reconcile manifest expectations
# MAGIC with both the registry and batch-filtered order facts. Exact decimal revenue and
# MAGIC missing-shard flags distinguish data integrity from business SLA breaches.
# MAGIC Publish shard-level and regional Gold Delta tables with run and batch provenance.

# COMMAND ----------
shard_columns = [
    "shard_id", "region", "sla_tier", "expected_row_count", "expected_gross_usd",
    "partition_key", "owner_team", "target_table",
]
manifest_shards = spark.createDataFrame(
    [{column: shard[column] for column in shard_columns} for shard in batch_manifest["shards"]],
    "shard_id STRING, region STRING, sla_tier STRING, expected_row_count LONG, "
    "expected_gross_usd STRING, partition_key STRING, owner_team STRING, target_table STRING",
).withColumn("expected_gross_usd", F.col("expected_gross_usd").cast("decimal(20,2)"))
actual_orders = spark.table(f"{NAMESPACE}.`raw_order_events`").where(
    F.col("batch_id") == F.lit(UPSTREAM_BATCH_ID)
)
actual_shards = actual_orders.groupBy("shard_id").agg(
    F.count("*").alias("actual_row_count"),
    F.sum("order_amount_usd").alias("actual_gross_usd"),
    F.sum(F.col("is_late_arrival").cast("long")).alias("late_arrival_count"),
    F.min("region").alias("actual_region_min"),
    F.max("region").alias("actual_region_max"),
    F.min("sla_tier").alias("actual_sla_min"),
    F.max("sla_tier").alias("actual_sla_max"),
)
registry = spark.table(f"{NAMESPACE}.`shard_catalog`").select(
    "shard_id",
    F.col("region").alias("registry_region"),
    F.col("sla_tier").alias("registry_sla_tier"),
    F.col("expected_row_count").alias("registry_row_count"),
    F.col("expected_gross_usd").alias("registry_gross_usd"),
)
reconciliation = (
    manifest_shards.join(registry, "shard_id", "left")
    .join(actual_shards, "shard_id", "left")
    .withColumn("missing_registry", F.col("registry_row_count").isNull())
    .withColumn("missing_orders", F.col("actual_row_count").isNull())
    .fillna({"actual_row_count": 0, "actual_gross_usd": 0, "late_arrival_count": 0})
    .withColumn("row_count_delta", F.col("actual_row_count") - F.col("expected_row_count"))
    .withColumn("gross_revenue_delta_usd", F.col("actual_gross_usd") - F.col("expected_gross_usd"))
    .withColumn(
        "late_arrival_ratio",
        F.when(F.col("actual_row_count") > 0, F.col("late_arrival_count") / F.col("actual_row_count"))
        .otherwise(F.lit(0.0)),
    )
    .withColumn(
        "sla_late_ratio_target",
        F.when(F.col("sla_tier") == "platinum", 0.02)
        .when(F.col("sla_tier") == "gold", 0.05)
        .otherwise(0.10),
    )
    .withColumn(
        "reconciliation_ok",
        F.coalesce(
            (~F.col("missing_registry")) & (~F.col("missing_orders"))
            & (F.col("row_count_delta") == 0) & (F.col("gross_revenue_delta_usd") == 0)
            & (F.col("registry_row_count") == F.col("expected_row_count"))
            & (F.col("registry_gross_usd") == F.col("expected_gross_usd"))
            & (F.col("registry_region") == F.col("region"))
            & (F.col("registry_sla_tier") == F.col("sla_tier"))
            & (F.col("actual_region_min") == F.col("region"))
            & (F.col("actual_region_max") == F.col("region"))
            & (F.col("actual_sla_min") == F.col("sla_tier"))
            & (F.col("actual_sla_max") == F.col("sla_tier")),
            F.lit(False),
        ),
    )
    .withColumn(
        "sla_status",
        F.when(~F.col("reconciliation_ok"), "DATA_MISMATCH")
        .when(F.col("late_arrival_ratio") <= F.col("sla_late_ratio_target"), "MET")
        .otherwise("BREACHED"),
    )
    .withColumn("batch_id", F.lit(UPSTREAM_BATCH_ID))
    .withColumn("job_run_id", F.lit(JOB_RUN_ID))
)
reconciliation.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(f"{NAMESPACE}.`manifest_shard_reconciliation`")
reconciled_shards = spark.table(f"{NAMESPACE}.`manifest_shard_reconciliation`")
regional_summary = (
    reconciled_shards.groupBy("region", "batch_id", "job_run_id")
    .agg(
        F.count("*").alias("shard_count"),
        F.sum("expected_row_count").alias("expected_order_count"),
        F.sum("actual_row_count").alias("actual_order_count"),
        F.sum("actual_gross_usd").alias("gross_revenue_usd"),
        F.sum("gross_revenue_delta_usd").alias("gross_revenue_delta_usd"),
        F.sum("late_arrival_count").alias("late_arrival_count"),
        F.sum((F.col("sla_status") == "BREACHED").cast("long")).alias("sla_breached_shards"),
        F.sum((~F.col("reconciliation_ok")).cast("long")).alias("mismatched_shards"),
    )
    .withColumn("late_arrival_ratio", F.col("late_arrival_count") / F.col("actual_order_count"))
    .withColumn(
        "sla_status",
        F.when(F.col("mismatched_shards") > 0, "DATA_MISMATCH")
        .when(F.col("sla_breached_shards") > 0, "BREACHED")
        .otherwise("MET"),
    )
)
regional_summary.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(f"{NAMESPACE}.`region_sla_summary`")
display(regional_summary.orderBy("region"))

# COMMAND ----------
# DBTITLE 1,Step 4 — Production Payload Router & Governance Audit Table
# MAGIC %md
# MAGIC ## Step 4 — Production Payload Router & Governance Audit Table
# MAGIC Follow the official sizing guidance: compact values **≤10,000 characters** use
# MAGIC Dynamic Value References (`{{tasks.<task>.values.<key>}}`); larger structured JSON
# MAGIC **up to 8 MB** uses `dbutils.jobs.taskValues.get()` on Serverless Env v6+ / DBR 19+.
# MAGIC For bulk datasets **above 8 MB**, persist Delta, Parquet, or a Volume artifact and
# MAGIC pass only its URI. This router recommends a transport; it never uploads data itself.
# MAGIC Persist one audit snapshot per showcase run, labeling interactive checksum evidence honestly.

# COMMAND ----------
def classify_handoff_pattern(payload_obj):
    serialized = json.dumps(payload_obj, sort_keys=True, separators=(",", ":"))
    payload_bytes = len(serialized.encode("utf-8"))
    if payload_bytes > MAX_JSON_BYTES:
        return "artifact_uri"
    if len(serialized) <= 10_000:
        return "dynamic_value_reference"
    return "task_values_get"


handoff_pattern = classify_handoff_pattern(batch_manifest)
audit = spark.createDataFrame(
    [{
        "job_run_id": JOB_RUN_ID,
        "batch_id": UPSTREAM_BATCH_ID,
        "payload_bytes": actual_bytes,
        "payload_mb": actual_bytes / (1024 * 1024),
        "legacy_limit_multiplier": legacy_limit_multiplier,
        "checksum_verified": checksum_verified,
        "handoff_pattern": handoff_pattern,
        "shard_count": len(batch_manifest["shards"]),
        "recorded_at": datetime.now(timezone.utc),
    }],
    "job_run_id STRING, batch_id STRING, payload_bytes LONG, payload_mb DOUBLE, "
    "legacy_limit_multiplier DOUBLE, checksum_verified BOOLEAN, handoff_pattern STRING, "
    "shard_count LONG, recorded_at TIMESTAMP",
)
audit.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{NAMESPACE}.`task_value_handoff_audit`"
)
display(spark.table(f"{NAMESPACE}.`task_value_handoff_audit`"))

# COMMAND ----------
# DBTITLE 1,Step 5 — Delta Observability, Job Run Timeline & Deterministic Verification Suite
# MAGIC %md
# MAGIC ## Step 5 — Delta Observability, Job Run Timeline & Deterministic Verification Suite
# MAGIC Inspect Delta history and physical table detail, then correlate the current run with
# MAGIC `system.lakeflow.job_run_timeline` when grants and ingestion freshness permit.
# MAGIC System-table observability is optional; deterministic data and integrity checks are not.
# MAGIC Verify exact shard coverage in both directions so an unexpected source shard cannot
# MAGIC hide behind a left join. An SLA breach is a synthetic business signal, not a failed reconciliation.

# COMMAND ----------
audit_history = spark.sql(f"DESCRIBE HISTORY {NAMESPACE}.`task_value_handoff_audit`")
display(audit_history)
display(spark.sql(f"DESCRIBE DETAIL {NAMESPACE}.`task_value_handoff_audit`"))
display(spark.sql(f"DESCRIBE HISTORY {NAMESPACE}.`region_sla_summary`"))
display(spark.sql(f"DESCRIBE DETAIL {NAMESPACE}.`region_sla_summary`"))

try:
    timeline = (
        spark.table("system.lakeflow.job_run_timeline")
        .where(F.col("run_id").cast("string") == F.lit(JOB_RUN_ID))
        .select("workspace_id", "job_id", "run_id", "period_start_time", "period_end_time", "result_state")
        .orderBy("period_start_time")
        .limit(20)
    )
    display(timeline)
    print("Timeline is best-effort: a current or interactive run may not appear yet.")
except Exception as observability_error:
    print(
        f"Note: job-run timeline unavailable ({type(observability_error).__name__}); "
        "system-table grants may be absent. Continuing with Delta observability."
    )

manifest_ids = manifest_shards.select("shard_id").distinct()
actual_ids = actual_orders.select("shard_id").distinct()
missing_shards = manifest_ids.join(actual_ids, "shard_id", "left_anti").count()
unexpected_shards = actual_ids.join(manifest_ids, "shard_id", "left_anti").count()
assert reconciled_shards.count() == 60
assert missing_shards == 0
assert unexpected_shards == 0
assert registry.count() == 60
assert registry.select("shard_id").distinct().count() == 60
assert reconciled_shards.where("missing_registry OR missing_orders").count() == 0
assert reconciled_shards.where(~F.col("reconciliation_ok")).count() == 0
assert actual_orders.count() == batch_manifest["total_order_count"] == 6000
assert spark.table(f"{NAMESPACE}.`region_sla_summary`").count() == 3
assert {
    region_row.region for region_row in spark.table(f"{NAMESPACE}.`region_sla_summary`").select("region").collect()
} == set(priority_regions)
assert actual_sha256 == upstream_sha256
assert audit_history.count() > 0
assert spark.table(f"{NAMESPACE}.`task_value_handoff_audit`").count() == 1
assert classify_handoff_pattern("x" * 9998) == "dynamic_value_reference"
assert classify_handoff_pattern("x" * 9999) == "task_values_get"
assert classify_handoff_pattern("x" * (MAX_JSON_BYTES - 2)) == "task_values_get"
assert classify_handoff_pattern("x" * MAX_JSON_BYTES) == "artifact_uri"
if not IS_INTERACTIVE:
    assert checksum_verified
    assert handoff_pattern == "task_values_get"
    assert 1_500_000 <= actual_bytes <= 2_200_000
print("PASS: 60 reconciled shards, 0 missing or unexpected shards, 6000 orders, 3 regions, verified digest and Delta history")

# COMMAND ----------
# DBTITLE 1,Key Takeaways
# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC 1. Pass structured control-plane metadata natively: this job hands off roughly **1.8 MB of JSON** on Serverless Env v6.
# MAGIC 2. Use **Dynamic Value References for compact inputs** and `taskValues.get()` for multi-MB dictionaries; keep business facts in Delta.
# MAGIC 3. **Canonical UTF-8 bytes and SHA-256** detect serialization or handoff drift before publishing downstream results.
# MAGIC 4. **Typed reconciliation, exact decimal revenue, and run provenance** connect task metadata to governed Gold and audit tables.
# MAGIC 5. **Fail loudly for missing job keys**, use honest interactive debug evidence, and combine deterministic checks with optional system-table observability.
# MAGIC
# MAGIC Remove the dedicated demo assets with `99_cleanup.py` or `databricks bundle run cleanup_demo -t dev`.
