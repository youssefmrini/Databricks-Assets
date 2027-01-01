# Databricks notebook source
# MAGIC %md
# MAGIC # Deep dive: production patterns for multi-MB task values
# MAGIC Reads the 265 KB manifest across tasks, contrasts dynamic references with `taskValues.get()`, proves fail-loud missing keys without `default`, enforces a strict JSON/size guard, and publishes a 1.67 MB manifest.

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
# MAGIC ## Read the 265 KB manifest across tasks with byte-exact integrity
# MAGIC Use [`dbutils.jobs.taskValues.get()`](https://docs.databricks.com/aws/en/jobs/task-values#reference) whenever a payload exceeds the 10,000-character dynamic reference cap. `debugValue` keeps interactive notebook sessions working without masking job errors.

# COMMAND ----------

debug_manifest = {"batch_id": "DEBUG-INTERACTIVE", "shipments": [
    {"id": "SHP-000001", "region": "NA-WEST", "carrier": "FreightLine", "delay": 45, "breached": True, "notes": "debug"}
]}
received = dbutils.jobs.taskValues.get(taskKey="quickstart", key="batch_manifest", debugValue=debug_manifest)
canonical = json.dumps(received, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
recv_bytes, recv_digest = len(canonical), hashlib.sha256(canonical).hexdigest()

spark.sql(
    """
    MERGE INTO manifest_audit AS t
    USING (SELECT 'received' AS stage, 'quickstart' AS task_key, 'batch_manifest' AS value_key,
                  :bytes AS payload_bytes, :cnt AS record_count, :sha AS sha256_digest) AS s
    ON t.stage = s.stage AND t.task_key = s.task_key AND t.value_key = s.value_key
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """,
    {"bytes": recv_bytes, "cnt": len(received["shipments"]), "sha": recv_digest},
)
print(f"Received {len(received['shipments']):,} shipments ({recv_bytes:,} B), sha256={recv_digest[:16]}...")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Choose dynamic references for small control metadata
# MAGIC Task parameters using `{{tasks.quickstart.values.manifest_summary}}` work across non-Python task types up to 10,000 characters. Fail loudly inside a job run if the reference did not resolve.

# COMMAND ----------

raw_param = dbutils.widgets.get("summary_param").strip()
in_job = received["batch_id"] != "DEBUG-INTERACTIVE"
if in_job:
    assert raw_param and not raw_param.startswith("{{"), "summary_param dynamic reference did not resolve in job run"
    param_summary = json.loads(raw_param)
    assert param_summary["sha256"] == recv_digest, "dynamic reference digest disagrees with taskValues.get()"
    assert param_summary["record_count"] == len(received["shipments"]), "record count mismatch"
    print(f"Dynamic ref matched taskValues.get(): batch={param_summary['batch_id']}, breached={param_summary['breached_count']}")
else:
    print("Interactive notebook run: summary_param is populated only when executed as a job task")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fail loudly on missing keys instead of setting `default`
# MAGIC Passing `default` masks renamed tasks or misspelled keys. Omitting `default` raises `ValueError` immediately when a key is missing in a job run.

# COMMAND ----------

def fetch_required_task_value(task_key: str, value_key: str):
    """Read a required upstream task value without default so missing keys fail loudly."""
    if not task_key or not value_key:
        raise ValueError("task_key and value_key must be non-empty strings")
    return dbutils.jobs.taskValues.get(taskKey=task_key, key=value_key)

try:
    fetch_required_task_value("quickstart", "typo_nonexistent_key")
    raise AssertionError("expected missing task value key to raise ValueError or TypeError")
except (ValueError, TypeError) as exc:
    print(f"Expected fail-loud error caught ({type(exc).__name__}): {str(exc)[:140]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Enforce strict JSON and 8 MB guards before publishing a 1.67 MB manifest
# MAGIC Reject non-string dictionary keys (including `None`), reject `NaN`/`Infinity`, and enforce the 8 MB UTF-8 budget before calling `taskValues.set()`. Publish a 1.67 MB manifest (33.9x legacy cap).

# COMMAND ----------

MAX_TASK_VALUE_BYTES = 8 * 1024 * 1024

def _validate_json_keys(obj) -> None:
    """Recursively ensure every dictionary uses non-empty string keys for strict JSON compliance."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if not isinstance(k, str) or not k:
                raise ValueError(f"Dictionary keys must be non-empty strings, got {k!r}")
            _validate_json_keys(v)
    elif isinstance(obj, list):
        for item in obj:
            _validate_json_keys(item)

def publish_guarded_task_value(key: str, value, max_bytes: int = MAX_TASK_VALUE_BYTES) -> tuple[int, str]:
    """Validate key, strict JSON (no NaN or None keys), and 8 MB UTF-8 budget before calling set()."""
    if not isinstance(key, str) or not key.strip():
        raise ValueError("Task value key must be a non-empty string")
    _validate_json_keys(value)
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(raw) > max_bytes:
        raise ValueError(f"Payload for '{key}' is {len(raw):,} bytes, exceeding {max_bytes:,}-byte budget")
    dbutils.jobs.taskValues.set(key=key, value=value)
    return len(raw), hashlib.sha256(raw).hexdigest()

# Synthetic 1,150-byte trace padding per shipment brings the manifest to ~1.67 MB (> 33x legacy 49,344-byte cap)
enriched = {
    "batch_id": received["batch_id"],
    "records": [{**r, "audit_trace": "trace-" + ("a" * 1150)} for r in received["shipments"]],
}
large_bytes, large_sha = publish_guarded_task_value("large_manifest", enriched)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Record the 1.67 MB digest and compute the downstream SLA rollup
# MAGIC Uses `MERGE` for idempotent audit logging and `INSERT OVERWRITE` so table and column `COMMENT`s set in `00_setup` stay intact.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, IntegerType, StringType, StructField, StructType

spark.sql(
    """
    MERGE INTO manifest_audit AS t
    USING (SELECT 'published' AS stage, 'deep_dive' AS task_key, 'large_manifest' AS value_key,
                  :bytes AS payload_bytes, :cnt AS record_count, :sha AS sha256_digest) AS s
    ON t.stage = s.stage AND t.task_key = s.task_key AND t.value_key = s.value_key
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """,
    {"bytes": large_bytes, "cnt": len(enriched["records"]), "sha": large_sha},
)

ship_schema = StructType([
    StructField("id", StringType()), StructField("region", StringType()),
    StructField("carrier", StringType()), StructField("delay", IntegerType()),
    StructField("breached", BooleanType()), StructField("notes", StringType()),
])
spark.createDataFrame(received["shipments"], schema=ship_schema).createOrReplaceTempView("received_shipments")
spark.sql("""
  INSERT OVERWRITE region_rollup
  SELECT region, CAST(count(*) AS INT), CAST(sum(CASE WHEN breached THEN 1 ELSE 0 END) AS INT), round(avg(delay), 2)
  FROM received_shipments GROUP BY region
""")
display(spark.sql("SELECT * FROM region_rollup ORDER BY region"))
