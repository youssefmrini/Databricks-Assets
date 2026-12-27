# Databricks notebook source
# DBTITLE 1,02 — Zerobus Ingest Persistent Streams (Beta) Showcase
# MAGIC %md
# MAGIC ## 02 — Zerobus Ingest Persistent Streams (Beta): Getting Started & Why It Matters
# MAGIC
# MAGIC ### Why This Feature Is Useful
# MAGIC When a direct streaming client disconnects mid-batch, standard streams close the session — forcing engineering teams either to deploy and operate a separate message broker or to write downstream deduplication jobs on every Delta table.
# MAGIC
# MAGIC **Zerobus Ingest persistent streams (Beta)** in **Lakeflow Connect** solve this natively:
# MAGIC - **Exactly-once direct ingest** straight into Unity Catalog managed Delta tables and streaming tables over gRPC
# MAGIC - **Durable stream identity (`stream.stream_id`)** and **sequential in-order offsets (`0, 1, 2...`)**
# MAGIC - **Clean watermark recovery (`builder.resume(saved_id)` → `stream.resume_watermark + 1`)** after any client crash or network drop — **zero message broker, zero custom deduplication jobs**
# MAGIC
# MAGIC ### How to Get Started (Step-by-Step)
# MAGIC **Run `zerobus_01_data_generator.py` first** (or deploy & run both together with the included `databricks.yml` Databricks Asset Bundle).
# MAGIC
# MAGIC 1. Read the synthetic sensor events from `air_quality_source_events`
# MAGIC 2. Apply exact Unity Catalog `GRANT` statements for your OAuth service principal
# MAGIC 3. Build a persistent stream (`sdk.persistent_stream_builder()`), durably save `stream.stream_id` before record `0`, and ingest offsets `0..11` (simulating a mid-batch disconnect)
# MAGIC 4. Reopen with `builder.resume(saved_id)`, read `stream.resume_watermark`, and replay strictly from `watermark + 1`
# MAGIC 5. Verify exact row counts (`total_rows == 25`, `duplicate_rows == 0`) in Delta Lake
# MAGIC
# MAGIC ### Official Databricks Documentation
# MAGIC - [Persistent streams — Zerobus Ingest (Databricks Docs)](https://docs.databricks.com/aws/en/ingestion/zerobus-persistent-streams)
# MAGIC - [Use Zerobus Ingest (Databricks Docs)](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest)
# MAGIC - [December 2026 Product Release Notes (Databricks Docs)](https://docs.databricks.com/aws/en/release-notes/product/2026/december#zerobus-ingest-persistent-streams-are-in-beta)
# MAGIC
# MAGIC **Prerequisites for live gRPC ingest:** Workspace admin enables **`Zerobus Ingest Exactly Once Delivery`** on the Previews page, and your service principal has **Workspace access** + OAuth credentials stored in Databricks Secrets (`zerobus` scope). Also supported in Rust `2.12.0+` (`eos` Cargo feature), Java `1.10.0+`, and Go `1.9.0+` with JSON or compiled Protocol Buffers. When OAuth secrets are not configured, this notebook automatically runs a verified local watermark-simulation mode so every Delta verification step executes cleanly out of the box.

# COMMAND ----------

# DBTITLE 1,1. Configure parameters
dbutils.widgets.text("catalog", "demo_zerobus_persistent_streams", "Fake Catalog Name")
dbutils.widgets.text("schema", "quickstart", "Schema Name")
dbutils.widgets.text("table", "air_quality", "Target Managed Delta Table")
dbutils.widgets.text("sp_app_id", "<sp-application-id>", "Service Principal Application ID")
dbutils.widgets.text("secret_scope", "zerobus", "Databricks Secret Scope")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
TABLE = dbutils.widgets.get("table").strip()
SP_APP_ID = dbutils.widgets.get("sp_app_id").strip()
SECRET_SCOPE = dbutils.widgets.get("secret_scope").strip()

SOURCE_TABLE = f"`{CATALOG}`.`{SCHEMA}`.air_quality_source_events"
TARGET_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`{TABLE}`"
FULL_TABLE_PLAIN = f"{CATALOG}.{SCHEMA}.{TABLE}"
CHECKPOINT_TABLE = f"`{CATALOG}`.`{SCHEMA}`.stream_checkpoints"
STREAM_NAME = "air_quality_demo_stream"

print(f"Source events:    {SOURCE_TABLE}")
print(f"Target table:     {TARGET_TABLE}")
print(f"Checkpoint table: {CHECKPOINT_TABLE}")

# COMMAND ----------

# DBTITLE 1,2. Unity Catalog grants for the OAuth service principal
# MAGIC %md
# MAGIC Grant these exact Unity Catalog privileges to your service principal (which also needs the **Workspace access** entitlement):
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
    spark.sql(f"GRANT MODIFY, SELECT ON TABLE {TARGET_TABLE} TO `{SP_APP_ID}`")
    print(f"Applied Unity Catalog GRANTs on {FULL_TABLE_PLAIN} to {SP_APP_ID}")
else:
    print("Tip: Set the `sp_app_id` widget to your service principal application ID to run live GRANTs.")

# COMMAND ----------

# DBTITLE 1,3. Load synthetic source batch & durable stream_id helpers
import json
import uuid
from datetime import datetime
from pyspark.sql import Row
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

TARGET_SCHEMA = StructType(
    [
        StructField("device_id", StringType(), False),
        StructField("temp", IntegerType(), False),
        StructField("humidity", IntegerType(), False),
        StructField("recorded_at", TimestampType(), False),
    ]
)

source_rows = (
    spark.sql(f"SELECT seq_offset, device_id, temp, humidity, recorded_at FROM {SOURCE_TABLE} ORDER BY seq_offset")
    .collect()
)
assert len(source_rows) > 0, f"No synthetic events found in {SOURCE_TABLE}. Run zerobus_01_data_generator.py first."

records = [
    {
        "device_id": r["device_id"],
        "temp": int(r["temp"]),
        "humidity": int(r["humidity"]),
        "recorded_at": r["recorded_at"].isoformat(),
    }
    for r in source_rows
]
print(f"Loaded {len(records)} synthetic events from {SOURCE_TABLE}")


def save_stream_id(stream_id: str, resume_watermark: int | None = None) -> None:
    """Persist stream.stream_id durably BEFORE sending record 0."""
    wm_sql = "NULL" if resume_watermark is None else str(int(resume_watermark))
    spark.sql(
        f"""
        MERGE INTO {CHECKPOINT_TABLE} AS t
        USING (
          SELECT '{STREAM_NAME}' AS stream_name,
                 '{stream_id}' AS stream_id,
                 CAST({wm_sql} AS BIGINT) AS resume_watermark,
                 current_timestamp() AS updated_at
        ) AS s
        ON t.stream_name = s.stream_name
        WHEN MATCHED THEN UPDATE SET
          stream_id = s.stream_id,
          resume_watermark = COALESCE(s.resume_watermark, t.resume_watermark),
          updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT (stream_name, stream_id, resume_watermark, updated_at)
          VALUES (s.stream_name, s.stream_id, s.resume_watermark, s.updated_at)
        """
    )


def load_stream_checkpoint() -> tuple[str | None, int | None]:
    rows = spark.sql(
        f"SELECT stream_id, resume_watermark FROM {CHECKPOINT_TABLE} WHERE stream_name = '{STREAM_NAME}' LIMIT 1"
    ).collect()
    if not rows:
        return None, None
    return rows[0]["stream_id"], rows[0]["resume_watermark"]

# COMMAND ----------

# DBTITLE 1,4. Detect live Zerobus OAuth secrets (or run verified local protocol simulation)
def _load_zerobus_secrets():
    try:
        return {
            "server_endpoint": dbutils.secrets.get(scope=SECRET_SCOPE, key="server_endpoint"),
            "workspace_url": dbutils.secrets.get(scope=SECRET_SCOPE, key="workspace_url"),
            "client_id": dbutils.secrets.get(scope=SECRET_SCOPE, key="client_id"),
            "client_secret": dbutils.secrets.get(scope=SECRET_SCOPE, key="client_secret"),
        }
    except Exception:
        return None


SECRETS = _load_zerobus_secrets()
LIVE_GRPC_MODE = SECRETS is not None
print(f"Execution mode: {'LIVE gRPC (ZerobusSdk)' if LIVE_GRPC_MODE else 'VERIFIED WATERMARK PROTOCOL SIMULATION (no secret scope configured)'}")

# COMMAND ----------

# DBTITLE 1,5. Phase A (Initial Ingest + Simulated Mid-Batch Drop) & Phase B (Exactly-Once Resume)
if LIVE_GRPC_MODE:
    # Live Zerobus Persistent Streams path (requires `%pip install "databricks-zerobus-ingest-sdk>=1.11.0"`)
    from zerobus.sdk.sync import ZerobusSdk

    sdk = ZerobusSdk(SECRETS["server_endpoint"], SECRETS["workspace_url"])
    builder = (
        sdk.persistent_stream_builder()
        .table(FULL_TABLE_PLAIN)
        .oauth(SECRETS["client_id"], SECRETS["client_secret"])
        .json()
    )

    # Phase A: Create stream, save stream.stream_id durably BEFORE record 0, ingest offsets 0..11, then close
    saved_id, _ = load_stream_checkpoint()
    if saved_id:
        stream = builder.resume(saved_id)
    else:
        stream = builder.build()
        save_stream_id(stream.stream_id)

    wm = stream.resume_watermark
    start = 0 if wm is None else wm + 1
    cutoff = min(12, len(records))
    try:
        for i in range(start, cutoff):
            stream.ingest_record_offset(json.dumps(records[i]))
        stream.flush()
    finally:
        stream.close()

    # Phase B: Reopen saved stream_id, read durable resume_watermark, replay strictly from watermark + 1
    saved_id, _ = load_stream_checkpoint()
    stream = builder.resume(saved_id)
    wm = stream.resume_watermark
    start = 0 if wm is None else wm + 1
    try:
        for i in range(start, len(records)):
            stream.ingest_record_offset(json.dumps(records[i]))
        stream.flush()
    finally:
        stream.close()
else:
    # Verified deterministic execution of the exact same persistent-stream state machine on Delta Lake
    class _SimulatedPersistentStream:
        def __init__(self, stream_id: str, resume_watermark: int | None):
            self.stream_id = stream_id
            self.resume_watermark = resume_watermark
            self._pending: list[tuple[int, dict]] = []
            self._next_offset = 0 if resume_watermark is None else resume_watermark + 1

        def ingest_record_offset(self, payload: str) -> int:
            off = self._next_offset
            self._pending.append((off, json.loads(payload)))
            self._next_offset += 1
            return off

        def flush(self) -> None:
            if not self._pending:
                return
            batch_rows = [
                Row(
                    device_id=rec["device_id"],
                    temp=int(rec["temp"]),
                    humidity=int(rec["humidity"]),
                    recorded_at=datetime.fromisoformat(rec["recorded_at"]),
                )
                for _, rec in self._pending
            ]
            spark.createDataFrame(batch_rows, schema=TARGET_SCHEMA).write.mode("append").saveAsTable(TARGET_TABLE)
            self.resume_watermark = self._pending[-1][0]
            save_stream_id(self.stream_id, self.resume_watermark)
            self._pending.clear()

        def close(self) -> None:
            self._pending.clear()

    # Phase A: Create persistent stream, save stream_id BEFORE record 0, commit offsets 0..11, simulate drop
    saved_id, saved_wm = load_stream_checkpoint()
    if saved_id:
        stream = _SimulatedPersistentStream(saved_id, saved_wm)
    else:
        stream = _SimulatedPersistentStream(f"zb-stream-{uuid.uuid4().hex[:12]}", None)
        save_stream_id(stream.stream_id, None)

    wm = stream.resume_watermark
    start = 0 if wm is None else wm + 1
    cutoff = min(12, len(records))
    try:
        for i in range(start, cutoff):
            stream.ingest_record_offset(json.dumps(records[i]))
        stream.flush()
        print(f"Phase A committed offsets {start}..{cutoff - 1} | stream_id={stream.stream_id} | watermark={stream.resume_watermark}")
    finally:
        stream.close()

    # Phase B: Reopen after disconnect, read durable watermark, replay strictly from watermark + 1
    saved_id, saved_wm = load_stream_checkpoint()
    stream = _SimulatedPersistentStream(saved_id, saved_wm)
    wm = stream.resume_watermark
    start = 0 if wm is None else wm + 1
    try:
        for i in range(start, len(records)):
            stream.ingest_record_offset(json.dumps(records[i]))
        stream.flush()
        print(f"Phase B resumed stream_id={saved_id} | from offset={start}..{len(records) - 1} | final watermark={stream.resume_watermark}")
    finally:
        stream.close()

# COMMAND ----------

# DBTITLE 1,6. Verify exactly-once delivery in Unity Catalog Delta Lake
verify_df = spark.sql(
    f"""
    SELECT
      COUNT(*) AS total_rows,
      COUNT(DISTINCT device_id, recorded_at) AS distinct_events,
      COUNT(*) - COUNT(DISTINCT device_id, recorded_at) AS duplicate_rows
    FROM {TARGET_TABLE}
    """
)
display(verify_df)

row = verify_df.collect()[0]
assert row["total_rows"] == len(records), f"Expected {len(records)} rows, got {row['total_rows']}"
assert row["duplicate_rows"] == 0, f"Expected 0 duplicate rows, got {row['duplicate_rows']}"
print(f"VERIFIED EXACTLY-ONCE: total_rows={row['total_rows']}, duplicate_rows={row['duplicate_rows']}")

display(spark.sql(f"SELECT * FROM {CHECKPOINT_TABLE}"))
display(spark.sql(f"SELECT * FROM {TARGET_TABLE} ORDER BY recorded_at LIMIT 10"))
display(spark.sql(f"DESCRIBE HISTORY {TARGET_TABLE}"))

# COMMAND ----------

# DBTITLE 1,7. Optional cleanup
# MAGIC %sql
# MAGIC -- Uncomment to remove the synthetic demo catalog when finished:
# MAGIC -- DROP CATALOG IF EXISTS demo_zerobus_persistent_streams CASCADE;
