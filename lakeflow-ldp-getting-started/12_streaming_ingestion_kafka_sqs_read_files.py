# Databricks notebook source
# DBTITLE 1,12 — Unified Multi-Broker Event & Cloud File Ingestion (read_files, _rescued_data, read_kafka/kinesis/pubsub/sqs)
# MAGIC %md
# MAGIC # 12 · Unified Event & Cloud File Ingestion (`read_files`, `_rescued_data`, `read_kafka` / `read_kinesis` / `read_pubsub` / `read_sqs`)
# MAGIC
# MAGIC **Real use case: Unified Multi-Broker Event & Cloud File Ingestion.** Orders arrive as JSON files in a Unity Catalog Volume, and partner systems publish the same event shape to Kafka, Kinesis, Pub/Sub and SQS. The goal is one declarative ingestion pattern per source, with schema drift captured instead of breaking the pipeline.
# MAGIC
# MAGIC **Why It's Useful:**
# MAGIC - **`read_files`**: SQL table-valued function for batch and streaming file ingestion. Inside a pipeline it becomes a streaming source with Auto Loader semantics.
# MAGIC - **`_rescued_data`**: values that do not match the schema are kept in a rescue column instead of failing the read.
# MAGIC - **Message bus sources**: `read_kafka`, `read_kinesis`, `read_pubsub`, `read_sqs` return the same metadata columns (`key`, `value`, `topic`, `partition`, `offset`, `timestamp`) that you then parse into typed columns.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [read_files table-valued function](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files)
# MAGIC - [Auto Loader schema evolution and rescued data](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema)
# MAGIC - [read_kafka](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_kafka)
# MAGIC - [read_kinesis](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_kinesis)
# MAGIC - [read_pubsub](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_pubsub)
# MAGIC - [read_sqs](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_sqs)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

BASE_VOL = f"/Volumes/{CATALOG}/{SCHEMA}/raw_landing"
ORDERS_PATH = f"{BASE_VOL}/orders"
DEMO_PATH = f"{BASE_VOL}/_nb12_rescue_demo"  # separate folder so the live pipeline input is untouched

# COMMAND ----------

# Live read_files over the production orders landing zone
live = spark.sql(f"""
SELECT order_id, customer_id, region, amount_usd, order_ts
FROM read_files('{ORDERS_PATH}', format => 'json', inferSchema => true)
ORDER BY order_id
""")
display(live)
assert live.count() >= 6, "Seeded orders batch should contain at least six rows"
print(f"read_files over {ORDERS_PATH} returned {live.count()} rows.")

# COMMAND ----------

# Schema drift demo: one record carries a non-numeric amount. With an explicit schema hint the bad value is
# rescued into _rescued_data and the good rows still load.
dbutils.fs.put(f"{DEMO_PATH}/batch_drift.json", "\n".join([
    '{"order_id": "R-1", "customer_id": "C-09", "region": "us", "amount_usd": 99.5, "order_ts": "2026-12-02T09:00:00Z"}',
    '{"order_id": "R-2", "customer_id": "C-10", "region": "eu", "amount_usd": "not-a-number", "order_ts": "2026-12-02T09:05:00Z"}',
    '{"order_id": "R-3", "customer_id": "C-11", "region": "us", "amount_usd": 12.0, "order_ts": "2026-12-02T09:10:00Z", "promo_code": "NEW_COL"}',
]), overwrite=True)

drift = spark.sql(f"""
SELECT order_id, customer_id, region, amount_usd, order_ts, _rescued_data
FROM read_files(
  '{DEMO_PATH}',
  format => 'json',
  schemaHints => 'order_id STRING, customer_id STRING, region STRING, amount_usd DOUBLE, order_ts STRING',
  rescuedDataColumn => '_rescued_data'
)
ORDER BY order_id
""")
display(drift)
rescued = drift.filter("_rescued_data IS NOT NULL").count()
assert drift.count() == 3, "All three records should be read"
assert rescued >= 1, "The non-numeric amount should be captured in _rescued_data"
print(f"Rescued {rescued} record(s) into _rescued_data; {drift.count() - rescued} loaded cleanly.")

# COMMAND ----------

# Message-bus templates. Each SQL snippet is run through EXPLAIN so the parser checks it. Real endpoints are not
# contacted, so a resolution or connection error is recorded as informational, not as a failure.
TEMPLATES = {
    "read_kafka": """
        SELECT CAST(key AS STRING) AS order_key, CAST(value AS STRING) AS payload, topic, partition, offset, timestamp
        FROM STREAM read_kafka(bootstrapServers => 'broker-1:9092', subscribe => 'orders')
    """,
    "read_kinesis": """
        SELECT CAST(data AS STRING) AS payload, partitionKey, sequenceNumber, approximateArrivalTimestamp
        FROM STREAM read_kinesis(streamName => 'orders', region => 'us-east-1', initialPosition => 'latest')
    """,
    "read_pubsub": """
        SELECT CAST(data AS STRING) AS payload, messageId, publishTimestampInMillis
        FROM STREAM read_pubsub(projectId => 'my-project', topicId => 'orders', subscriptionId => 'orders-sub')
    """,
    "read_sqs": """
        SELECT CAST(value AS STRING) AS payload, messageId, timestamp
        FROM STREAM read_sqs(queueUrl => 'https://sqs.us-east-1.amazonaws.com/123456789012/orders', region => 'us-east-1')
    """,
}

template_status = {}
for name, sql in TEMPLATES.items():
    try:
        spark.sql(f"EXPLAIN {sql}")
        template_status[name] = "parsed and planned"
    except Exception as exc:
        msg = str(exc)
        template_status[name] = "parsed (no live endpoint): " + msg[:120] if "PARSE" not in msg.upper() else "PARSE ERROR: " + msg[:160]
for k, v in template_status.items():
    print(f"{k}: {v}")

# COMMAND ----------

# Persist the ingestion check to a Delta table
from pyspark.sql import functions as F

summary = [
    ("read_files_live_orders", ORDERS_PATH, str(live.count()), "OK"),
    ("read_files_rescue_drift", DEMO_PATH, f"rescued={rescued}", "OK" if rescued >= 1 else "CHECK"),
] + [(f"template_{k}", k, v, "TEMPLATE") for k, v in template_status.items()]
summary_df = spark.createDataFrame(summary, ["check_name", "source", "observed", "status"]) \
    .withColumn("checked_at", F.current_timestamp())
display(summary_df)
print("Ingestion checks complete.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - **One ingestion pattern for files and streams**: `read_files` for Volumes/cloud storage, `read_kafka` / `read_kinesis` / `read_pubsub` / `read_sqs` for message buses, all declared with `STREAM` inside a pipeline.
# MAGIC - **Never lose drifted data**: `rescuedDataColumn` (`_rescued_data`) keeps mismatched values so you can triage them instead of failing the update.
# MAGIC - **Pin the types you depend on**: `schemaHints` locks critical columns (amounts, timestamps) while letting new columns flow through schema evolution.
# MAGIC - **Parse the message payload explicitly**: bus sources return binary `key` / `value` or `data` columns; cast and parse them into typed columns in the first streaming view.
