# Databricks notebook source
# DBTITLE 1,01 — Fake Catalog & Synthetic IoT Data Generator
# MAGIC %md
# MAGIC ## 01 — Generate Fake Catalog & Synthetic Air-Quality Sensor Data
# MAGIC Creates the parameterized fake Unity Catalog catalog, schema, target managed Delta tables, and a realistic synthetic IoT air-quality source dataset (`air_quality_source_events`) used by **`Zerobus Persistent Streams.py`**.
# MAGIC
# MAGIC - **100% synthetic data** (`sensor-01`..`sensor-05`, zero real PII)
# MAGIC - **Idempotent:** safe to re-run at any time
# MAGIC - **Works on any workspace:** leave `managed_location` blank on workspaces with default storage enabled, or pass a cloud storage URI (`s3://...`, `abfss://...`, `gs://...`) on workspaces that require an explicit `MANAGED LOCATION`.

# COMMAND ----------

# DBTITLE 1,1. Configure parameters
dbutils.widgets.text("catalog", "demo_zerobus_persistent_streams", "Fake Catalog Name")
dbutils.widgets.text("schema", "quickstart", "Schema Name")
dbutils.widgets.text("managed_location", "", "Optional Managed Location URI (blank = workspace default)")
dbutils.widgets.text("num_events", "25", "Number of Synthetic Events")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
MANAGED_LOCATION = dbutils.widgets.get("managed_location").strip()
NUM_EVENTS = int(dbutils.widgets.get("num_events").strip() or "25")

print(f"Catalog:    {CATALOG}")
print(f"Schema:     {SCHEMA}")
print(f"Num events: {NUM_EVENTS}")

# COMMAND ----------

# DBTITLE 1,2. Create fake Unity Catalog catalog & schema
if MANAGED_LOCATION:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}` MANAGED LOCATION '{MANAGED_LOCATION}'")
else:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
print(f"Verified catalog & schema: {CATALOG}.{SCHEMA}")

# COMMAND ----------

# DBTITLE 1,3. Create managed Delta tables (source batch, target table, checkpoint state)
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.air_quality_source_events (
  seq_offset  BIGINT,
  device_id   STRING,
  temp        INT,
  humidity    INT,
  recorded_at TIMESTAMP
)
USING DELTA
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.air_quality (
  device_id   STRING,
  temp        INT,
  humidity    INT,
  recorded_at TIMESTAMP
)
USING DELTA
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.stream_checkpoints (
  stream_name      STRING,
  stream_id        STRING,
  resume_watermark BIGINT,
  updated_at       TIMESTAMP
)
USING DELTA
""")

# COMMAND ----------

# DBTITLE 1,4. Populate realistic synthetic IoT sensor events
from datetime import datetime, timedelta, timezone
from pyspark.sql import Row
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType

base_ts = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
devices = ["sensor-01", "sensor-02", "sensor-03", "sensor-04", "sensor-05"]

source_schema = StructType(
    [
        StructField("seq_offset", LongType(), False),
        StructField("device_id", StringType(), False),
        StructField("temp", IntegerType(), False),
        StructField("humidity", IntegerType(), False),
        StructField("recorded_at", TimestampType(), False),
    ]
)

rows = [
    Row(
        seq_offset=idx,
        device_id=devices[idx % len(devices)],
        temp=19 + (idx % 10),
        humidity=38 + ((idx * 3) % 25),
        recorded_at=base_ts + timedelta(seconds=idx * 15),
    )
    for idx in range(NUM_EVENTS)
]

df = spark.createDataFrame(rows, schema=source_schema)
df.write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.air_quality_source_events")

count = spark.table(f"`{CATALOG}`.`{SCHEMA}`.air_quality_source_events").count()
print(f"Generated {count} synthetic events in {CATALOG}.{SCHEMA}.air_quality_source_events")
display(spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.air_quality_source_events ORDER BY seq_offset LIMIT 10"))
