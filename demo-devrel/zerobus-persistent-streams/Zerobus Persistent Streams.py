# Databricks notebook source
# DBTITLE 1,Zerobus Ingest Persistent Streams (Beta)
# MAGIC %md
# MAGIC ## Zerobus Ingest Persistent Streams (Beta) — Exactly-Once Direct Lakehouse Ingest
# MAGIC Deliver **exactly-once** streaming writes straight into Unity Catalog managed Delta tables and streaming tables over gRPC — with **zero message broker** and **zero custom deduplication jobs**.
# MAGIC
# MAGIC 1. Configure demo widgets & create a fake Unity Catalog catalog, schema, managed Delta table, and checkpoint table
# MAGIC 2. Grant Unity Catalog privileges to your OAuth service principal
# MAGIC 3. Install `databricks-zerobus-ingest-sdk>=1.11.0` & generate realistic synthetic IoT sensor events
# MAGIC 4. Build a persistent stream, durably save `stream.stream_id` before record `0`, and ingest sequential offsets
# MAGIC 5. Simulate a mid-batch disconnect and resume cleanly from `stream.resume_watermark + 1`
# MAGIC 6. Verify exact row counts and zero duplicate rows in Delta Lake
# MAGIC
# MAGIC **Prerequisites:** Workspace admin enables the **`Zerobus Ingest Exactly Once Delivery`** preview on the Previews page, and your service principal has **Workspace access** + OAuth credentials stored in Databricks Secrets. Also supported in Rust `2.12.0+` (`eos` Cargo feature), Java `1.10.0+`, and Go `1.9.0+` with JSON or compiled Protocol Buffers.

# COMMAND ----------

# DBTITLE 1,1. Configure parameters & create fake catalog, schema, and tables
dbutils.widgets.text("catalog", "demo_zerobus_persistent_streams", "Target Fake Catalog")
dbutils.widgets.text("schema", "quickstart", "Target Schema")
dbutils.widgets.text("table", "air_quality", "Target Managed Delta Table")
dbutils.widgets.text("sp_app_id", "<sp-application-id>", "Service Principal Application ID")
dbutils.widgets.text("secret_scope", "zerobus", "Databricks Secret Scope")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
TABLE = dbutils.widgets.get("table")
SP_APP_ID = dbutils.widgets.get("sp_app_id")
SECRET_SCOPE = dbutils.widgets.get("secret_scope")
FULL_TABLE = f"{CATALOG}.{SCHEMA}.{TABLE}"
CHECKPOINT_TABLE = f"{CATALOG}.{SCHEMA}.stream_checkpoints"

print(f"Target table:     {FULL_TABLE}")
print(f"Checkpoint table: {CHECKPOINT_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC > **Note on workspace storage:** On Unity Catalog workspaces with default storage enabled, `CREATE CATALOG IF NOT EXISTS` works directly. On workspaces without default storage, append `MANAGED LOCATION 's3://<your-bucket>/demo_zerobus_persistent_streams'` (or `abfss://...` / `gs://...`).

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.`{TABLE}` (
  device_id   STRING,
  temp        INT,
  humidity    INT,
  recorded_at TIMESTAMP
)
USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.stream_checkpoints (
  stream_name STRING,
  stream_id   STRING,
  updated_at  TIMESTAMP
)
USING DELTA
""")

display(spark.sql(f"SHOW TABLES IN `{CATALOG}`.`{SCHEMA}`"))

# COMMAND ----------

# DBTITLE 1,2. Unity Catalog grants for the OAuth service principal
# MAGIC %md
# MAGIC Run these exact Unity Catalog `GRANT` statements (replacing `<sp-application-id>` with your service principal's application ID, which must also have the **Workspace access** entitlement):
# MAGIC
# MAGIC ```sql
# MAGIC GRANT USE CATALOG ON CATALOG demo_zerobus_persistent_streams TO `<sp-application-id>`;
# MAGIC GRANT USE SCHEMA ON SCHEMA demo_zerobus_persistent_streams.quickstart TO `<sp-application-id>`;
# MAGIC GRANT MODIFY, SELECT ON TABLE demo_zerobus_persistent_streams.quickstart.air_quality TO `<sp-application-id>`;
# MAGIC ```

# COMMAND ----------

if SP_APP_ID and SP_APP_ID != "<sp-application-id>":
    spark.sql(f"GRANT USE CATALOG ON CATALOG `{CATALOG}` TO `{SP_APP_ID}`")
    spark.sql(f"GRANT USE SCHEMA ON SCHEMA `{CATALOG}`.`{SCHEMA}` TO `{SP_APP_ID}`")
    spark.sql(f"GRANT MODIFY, SELECT ON TABLE `{CATALOG}`.`{SCHEMA}`.`{TABLE}` TO `{SP_APP_ID}`")
    print(f"Granted Unity Catalog privileges on {FULL_TABLE} to {SP_APP_ID}")
else:
    print("Set the `sp_app_id` widget to your service principal application ID to execute the GRANT statements.")

# COMMAND ----------

# DBTITLE 1,3. Install Zerobus Ingest Python SDK (>= 1.11.0)
# MAGIC %pip install --quiet "databricks-zerobus-ingest-sdk>=1.11.0"
# MAGIC %restart_python

# COMMAND ----------

# DBTITLE 1,4. Generate synthetic IoT air-quality events & durable checkpoint helpers
import json
from datetime import datetime, timedelta, timezone

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
TABLE = dbutils.widgets.get("table")
SECRET_SCOPE = dbutils.widgets.get("secret_scope")
FULL_TABLE = f"{CATALOG}.{SCHEMA}.{TABLE}"
CHECKPOINT_TABLE = f"{CATALOG}.{SCHEMA}.stream_checkpoints"
STREAM_NAME = "air_quality_demo_stream"


def generate_synthetic_events(n: int = 25) -> list[dict]:
    """Generate realistic synthetic IoT air-quality readings (zero real PII)."""
    base_ts = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    devices = ["sensor-01", "sensor-02", "sensor-03", "sensor-04", "sensor-05"]
    events = []
    for idx in range(n):
        events.append(
            {
                "device_id": devices[idx % len(devices)],
                "temp": 19 + (idx % 10),
                "humidity": 38 + ((idx * 3) % 25),
                "recorded_at": (base_ts + timedelta(seconds=idx * 15)).isoformat(),
            }
        )
    return events


def save_stream_id(stream_id: str) -> None:
    """Persist stream.stream_id durably BEFORE sending record 0."""
    spark.sql(
        f"""
        MERGE INTO {CHECKPOINT_TABLE} AS t
        USING (SELECT '{STREAM_NAME}' AS stream_name, '{stream_id}' AS stream_id, current_timestamp() AS updated_at) AS s
        ON t.stream_name = s.stream_name
        WHEN MATCHED THEN UPDATE SET stream_id = s.stream_id, updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT (stream_name, stream_id, updated_at) VALUES (s.stream_name, s.stream_id, s.updated_at)
        """
    )


def load_stream_id() -> str | None:
    """Load previously saved stream_id to resume after a client restart or disconnect."""
    rows = spark.sql(
        f"SELECT stream_id FROM {CHECKPOINT_TABLE} WHERE stream_name = '{STREAM_NAME}' LIMIT 1"
    ).collect()
    return rows[0]["stream_id"] if rows else None


records = generate_synthetic_events(25)
print(f"Generated {len(records)} synthetic air-quality events. Sample:")
print(json.dumps(records[:3], indent=2))

# COMMAND ----------

# DBTITLE 1,5. Build persistent stream, persist stream_id, and ingest first half (simulate mid-batch disconnect)
from zerobus.sdk.sync import ZerobusSdk

SERVER_ENDPOINT = dbutils.secrets.get(scope=SECRET_SCOPE, key="server_endpoint")
WORKSPACE_URL = dbutils.secrets.get(scope=SECRET_SCOPE, key="workspace_url")
CLIENT_ID = dbutils.secrets.get(scope=SECRET_SCOPE, key="client_id")
CLIENT_SECRET = dbutils.secrets.get(scope=SECRET_SCOPE, key="client_secret")

sdk = ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL)
builder = (
    sdk.persistent_stream_builder()
    .table(FULL_TABLE)
    .oauth(CLIENT_ID, CLIENT_SECRET)
    .json()
)

# Phase A: Create stream, save stream_id durably BEFORE record 0, ingest offsets 0..11, then close (simulated drop)
saved_id = load_stream_id()
if saved_id:
    stream = builder.resume(saved_id)
else:
    stream = builder.build()
    save_stream_id(stream.stream_id)

wm = stream.resume_watermark
start = 0 if wm is None else wm + 1
mid_batch_cutoff = min(12, len(records))

try:
    for i in range(start, mid_batch_cutoff):
        offset = stream.ingest_record_offset(json.dumps(records[i]))
    stream.flush()
    print(f"Committed initial offsets {start}..{mid_batch_cutoff - 1} on stream_id={stream.stream_id}")
finally:
    stream.close()

# COMMAND ----------

# DBTITLE 1,6. Resume after disconnect from stream.resume_watermark + 1 (Zero Duplicates!)
saved_id = load_stream_id()
assert saved_id is not None, "Expected persisted stream_id from Phase A"

stream = builder.resume(saved_id)
wm = stream.resume_watermark
start = 0 if wm is None else wm + 1
print(f"Resumed stream_id={saved_id} | durable resume_watermark={wm} | replaying from offset={start}")

try:
    for i in range(start, len(records)):
        stream.ingest_record_offset(json.dumps(records[i]))
    stream.flush()
    print(f"Committed remaining offsets {start}..{len(records) - 1} with exactly-once semantics.")
finally:
    stream.close()

# COMMAND ----------

# DBTITLE 1,7. Verify exactly-once delivery in Unity Catalog Delta Lake
display(
    spark.sql(
        f"""
        SELECT
          COUNT(*) AS total_rows,
          COUNT(DISTINCT device_id, recorded_at) AS distinct_events,
          COUNT(*) - COUNT(DISTINCT device_id, recorded_at) AS duplicate_rows
        FROM `{CATALOG}`.`{SCHEMA}`.`{TABLE}`
        """
    )
)

display(spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.`{TABLE}` ORDER BY recorded_at LIMIT 10"))
display(spark.sql(f"DESCRIBE HISTORY `{CATALOG}`.`{SCHEMA}`.`{TABLE}`"))

# COMMAND ----------

# DBTITLE 1,8. Optional cleanup
# MAGIC %sql
# MAGIC -- Uncomment to remove the synthetic demo catalog when finished:
# MAGIC -- DROP CATALOG IF EXISTS demo_zerobus_persistent_streams CASCADE;
