# Databricks notebook source
# DBTITLE 1,11 — Real-Time Mode, @dp.update_flow & @dp.foreach_sink Custom Row Sinks
# MAGIC %md
# MAGIC # 11 · Real-Time Mode (`@dp.update_flow` + `pipelines.trigger: RealTime`) & Custom Row-Level Sinks (`@dp.foreach_sink`)
# MAGIC
# MAGIC **Real use case: Millisecond Fraud & Alert Pipelines.** High-latency telemetry events must reach downstream alerting systems within seconds, and each alert needs custom per-row logic (for example, a call to a paging API) that a plain Delta sink cannot express.
# MAGIC
# MAGIC **Why It's Useful:**
# MAGIC - **Real-Time Mode**: a continuous pipeline with `pipelines.trigger: "RealTime"` and `pipelines.trigger.interval` in `spark_conf` runs micro-batches at low latency. Spark exposes it through `spark.databricks.streaming.realTimeMode.enabled`.
# MAGIC - **`@dp.update_flow(target=...)`**: writes a streaming query into a sink created with `dp.create_sink(...)`. Append and update flows are the only flow types that support sinks.
# MAGIC - **`@dp.foreach_sink`**: a row-level handler called once per row, for custom destinations such as an alerting API or a message bus.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Real-time mode](https://docs.databricks.com/aws/en/ldp/real-time-mode)
# MAGIC - [Update flow reference](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-update-flow)
# MAGIC - [foreach_sink reference](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-foreach-sink)
# MAGIC - [Sinks reference](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-sink)
# MAGIC
# MAGIC **Scope note:** a real-time pipeline is continuous and needs a Kafka/Event Hubs/MSK/Kinesis endpoint, so this notebook does not start one. It (1) validates the pipeline code patterns below for syntax, (2) runs the per-row handler logic live against the `telemetry_unified_st` streaming table, and (3) writes the dispatch audit to `realtime_sink_dispatch_log`.

# COMMAND ----------

import ast
import re
import json
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

TELEMETRY_FQ = f"`{CATALOG}`.`{SCHEMA}`.telemetry_unified_st"
LOG_FQ = f"`{CATALOG}`.`{SCHEMA}`.realtime_sink_dispatch_log"

# COMMAND ----------

# Pipeline code patterns (kept as text so this notebook stays runnable). Each snippet is parsed with ast to
# prove the syntax is valid Python before it is copied into a real-time pipeline source file.
UPDATE_FLOW_TEMPLATE = '''
from pyspark import pipelines as dp
from pyspark.sql import functions as F

dp.create_sink("high_latency_alert_sink", "kafka", {
    "kafka.bootstrap.servers": broker_address,
    "topic": "high_latency_alerts",
})

@dp.update_flow(name="high_latency_alert_flow", target="high_latency_alert_sink")
def high_latency_alert_flow():
    return (
        spark.readStream.table("telemetry_unified_st")
        .filter("latency_ms >= 150")
        .select(F.to_json(F.struct("event_id", "region", "device_id", "latency_ms")).alias("value"))
    )
'''

FOREACH_SINK_TEMPLATE = '''
from pyspark import pipelines as dp

@dp.foreach_sink(name="pager_sink")
def page_on_high_latency(row):
    # Called once per row. Replace the print with a call to your paging or messaging API.
    print(f"ALERT event={row.event_id} region={row.region} latency_ms={row.latency_ms}")
'''

REALTIME_CONF_TEMPLATE = {
    "spark_conf": {
        "pipelines.trigger": "RealTime",
        "pipelines.trigger.interval": "5 minutes",
    }
}

validated = {}
for name, code in [("update_flow", UPDATE_FLOW_TEMPLATE), ("foreach_sink", FOREACH_SINK_TEMPLATE)]:
    ast.parse(code)
    validated[name] = "syntax OK"
print("Validated pipeline code patterns:", validated)
print("Real-time trigger config:", json.dumps(REALTIME_CONF_TEMPLATE))

# COMMAND ----------

# Live: take high-latency alerts from the unified telemetry streaming table
alerts_df = spark.table(TELEMETRY_FQ).filter("latency_ms >= 150").select("event_id", "region", "device_id", "latency_ms", "event_ts")
alerts = alerts_df.orderBy("event_ts").collect()
display(alerts_df.orderBy("event_ts"))
print(f"High-latency alerts available for dispatch: {len(alerts)}")

# COMMAND ----------

# Python per-row handler simulation of a foreach_sink: one call per row, failures are captured per row
class PagerHandler:
    def __init__(self):
        self.dispatched = []

    def process(self, row):
        self.dispatched.append({
            "event_id": row["event_id"],
            "region": row["region"],
            "latency_ms": int(row["latency_ms"]),
            "handler": "pager_sink",
            "status": "DISPATCHED",
            "dispatched_at": datetime.now(timezone.utc).isoformat(),
        })

handler = PagerHandler()
failures = []
for row in alerts:
    try:
        handler.process(row)
    except Exception as exc:  # per-row isolation, as a real foreach_sink does
        failures.append({"event_id": row["event_id"], "error": str(exc)[:200]})

print(f"Dispatched {len(handler.dispatched)} alert(s), {len(failures)} failure(s)")

# COMMAND ----------

# Persist the dispatch log as a Delta table
from pyspark.sql import functions as F

log_rows = handler.dispatched + [
    {"event_id": f["event_id"], "region": None, "latency_ms": None, "handler": "pager_sink",
     "status": "FAILED", "dispatched_at": datetime.now(timezone.utc).isoformat()}
    for f in failures
]
if log_rows:
    log_df = spark.createDataFrame(log_rows).withColumn("dispatched_at", F.to_timestamp("dispatched_at"))
else:
    log_df = spark.createDataFrame([], "event_id string, region string, latency_ms int, handler string, status string, dispatched_at timestamp")
log_df.write.format("delta").mode("overwrite").saveAsTable(LOG_FQ)

display(spark.table(LOG_FQ).orderBy("dispatched_at"))
assert spark.table(LOG_FQ).filter("status = 'FAILED'").count() == 0, "No row should fail in the simulation"
assert spark.table(LOG_FQ).count() == len(alerts)
print("Real-time alert dispatch simulation logged cleanly to realtime_sink_dispatch_log!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - **Real-Time Mode** = continuous pipeline + `pipelines.trigger: RealTime` in `spark_conf`; it is for streaming sinks, not for batch Delta tables.
# MAGIC - **`@dp.update_flow`** is the flow type that writes into a `dp.create_sink(...)` target (Kafka, Event Hubs, MSK, Kinesis, or a custom sink). Delta tables are not valid update-flow targets.
# MAGIC - **`@dp.foreach_sink`** runs your Python handler once per row, which is the right place for paging, webhooks, or custom APIs. Keep handlers idempotent: retries re-deliver rows.
# MAGIC - **Validate the syntax before deploying**: this notebook parses each pipeline snippet with `ast` so a typo never reaches a continuous pipeline.
