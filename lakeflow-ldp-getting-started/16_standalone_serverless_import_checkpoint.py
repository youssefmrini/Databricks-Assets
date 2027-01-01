# Databricks notebook source
# DBTITLE 1,16 — Standalone Serverless Declarative Tables, Structured Streaming Migration (import_checkpoint) & Readiness Checks
# MAGIC %md
# MAGIC # 16 · Standalone Serverless MVs/STs, Structured Streaming → SDP Migration (`import_checkpoint`) & Migration Readiness
# MAGIC
# MAGIC **Real use case: Zero-Downtime Migration & Ad-Hoc Declarative Tables.** A team runs a Structured Streaming job in production. They want to move it to Lakeflow Spark Declarative Pipelines without reprocessing history, and they need a quick declarative table for an ad-hoc analysis without spinning up a full pipeline.
# MAGIC
# MAGIC **Why It's Useful:**
# MAGIC - **Standalone declarative tables**: `@dp.materialized_view` / `@dp.table` and SQL `CONSTRAINT ... EXPECT` run in a notebook on Serverless, with no pipeline. Limits apply: no `private=True`, no `REFRESH` statement, no schedule. To refresh, re-run the decorator.
# MAGIC - **`import_checkpoint`** (Beta, `@dp.append_flow`): imports an existing Structured Streaming checkpoint so the flow continues from its last offset instead of reprocessing.
# MAGIC - **Migration operations**: versionless pipelines, target freshness, continuous-pipeline maintenance windows, and DLT-META templating for many similar pipelines.
# MAGIC - **Observability**: `system.lakeflow.pipeline_events` is the GA event log table; `system.lakeflow_pipeline_events_preview.pipeline_events` is the preview schema. This notebook probes both.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Standalone materialized views and streaming tables](https://docs.databricks.com/aws/en/ldp/standalone)
# MAGIC - [Migrate a Structured Streaming checkpoint](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow)
# MAGIC - [Versionless pipelines and target freshness](https://docs.databricks.com/aws/en/ldp/configure-pipeline)
# MAGIC - [Pipeline event log](https://docs.databricks.com/aws/en/ldp/monitor-event-log)
# MAGIC - [DLT-META](https://github.com/databrickslabs/dlt-meta)

# COMMAND ----------

import ast
import re

from pyspark import pipelines as dp
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

SCHEMA_FQ = f"`{CATALOG}`.`{SCHEMA}`"
SILVER_FQ = f"{SCHEMA_FQ}.orders_silver_clean"
STANDALONE_MV = f"{SCHEMA_FQ}.standalone_region_mv"
READINESS_FQ = f"{SCHEMA_FQ}.sdp_migration_readiness"

checks = []  # (check_name, observed, status)

# COMMAND ----------

# Step 1: Standalone Python materialized view (no pipeline). The live Silver table is the source.
try:
    @dp.materialized_view(name=f"{CATALOG}.{SCHEMA}.standalone_region_mv", comment="Ad-hoc standalone MV")
    def standalone_region_mv():
        return (
            spark.read.table(f"{CATALOG}.{SCHEMA}.orders_silver_clean")
            .groupBy("region")
            .agg(F.count("*").alias("order_count"), F.round(F.sum("amount_usd"), 2).alias("total_usd"))
        )
    standalone_rows = spark.table(STANDALONE_MV).count()
    checks.append(("standalone_python_mv", f"rows={standalone_rows}", "OK" if standalone_rows > 0 else "CHECK"))
    display(spark.table(STANDALONE_MV))
except Exception as exc:
    checks.append(("standalone_python_mv", str(exc)[:160], "CHECK"))
    print("Standalone Python MV error:", str(exc)[:200])

# COMMAND ----------

# Step 2: SQL CONSTRAINT ... EXPECT outside a pipeline (standalone materialized view with a data-quality expectation)
try:
    spark.sql(f"""
    CREATE OR REPLACE MATERIALIZED VIEW {SCHEMA_FQ}.standalone_valid_orders (
      CONSTRAINT positive_amount EXPECT (amount_usd > 0) ON VIOLATION DROP ROW,
      CONSTRAINT has_customer EXPECT (customer_id IS NOT NULL)
    )
    AS SELECT order_id, customer_id, region, amount_usd FROM {SILVER_FQ}
    """)
    valid_count = spark.table(f"{SCHEMA_FQ}.standalone_valid_orders").count()
    checks.append(("standalone_sql_constraint_expect", f"rows={valid_count}", "OK"))
except Exception as exc:
    checks.append(("standalone_sql_constraint_expect", str(exc)[:160], "CHECK"))
    print("SQL CONSTRAINT EXPECT probe:", str(exc)[:200])

# COMMAND ----------

# Step 3: Probe the pipeline event log tables that exist on this workspace
def table_exists(fq_parts):
    try:
        spark.sql(f"SELECT 1 FROM {fq_parts} LIMIT 1").collect()
        return True, "readable"
    except Exception as exc:
        return False, str(exc)[:140]

probe = {}
for name in ["system.lakeflow.pipeline_events", "system.lakeflow_pipeline_events_preview.pipeline_events"]:
    ok, msg = table_exists(name)
    probe[name] = ok
    checks.append((f"event_log_{name}", msg if not ok else "readable", "OK" if ok else "UNAVAILABLE"))
    print(f"{name}: {'readable' if ok else 'not available: ' + msg}")

event_table = next((n for n in probe if probe[n]), None)
print("Event log table used for readiness:", event_table or "none readable")

# COMMAND ----------

# Step 4: import_checkpoint and migration templates, parsed with ast
IMPORT_CHECKPOINT_TEMPLATE = '''
from pyspark import pipelines as dp

@dp.append_flow(
    target="orders_bronze_st",
    name="resume_legacy_stream",
    import_checkpoint="/Volumes/youssef_demo/lakeflow_ldp_getting_started/checkpoints/legacy_orders",
)
def resume_legacy_stream():
    return spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").load(
        "/Volumes/youssef_demo/lakeflow_ldp_getting_started/raw_landing/orders"
    )
'''
DLT_META_TEMPLATE = '''
# DLT-META: one metadata row per dataflow spec, rendered into @dp.table definitions
SPECS = [
    {"target": "orders_bronze_st", "source": "/Volumes/.../raw_landing/orders", "format": "json"},
    {"target": "telemetry_unified_st", "source": "/Volumes/.../raw_landing/telemetry_us", "format": "json"},
]
'''
for name, code in [("import_checkpoint", IMPORT_CHECKPOINT_TEMPLATE), ("dlt_meta_specs", DLT_META_TEMPLATE)]:
    ast.parse(code)
    checks.append((f"template_{name}", "ast.parse OK", "TEMPLATE"))
    print(f"{name}: syntax OK")

# Versionless, target freshness and maintenance windows are pipeline settings, shown as configuration only.
PIPELINE_SETTINGS_TEMPLATE = {
    "channel": "CURRENT",  # versionless pipelines follow the current runtime
    "continuous": False,
    "target_freshness": "1 hour",  # per-table freshness target, set on the pipeline or table
    "maintenance_window": {"day": "SUNDAY", "start_hour": 2, "duration_hours": 2},  # continuous pipelines only
}
print("Pipeline settings template:", PIPELINE_SETTINGS_TEMPLATE)

# COMMAND ----------

# Step 5: Persist the migration readiness report
readiness_df = spark.createDataFrame(
    [(c, o, s) for c, o, s in checks],
    ["check_name", "observed", "status"],
).withColumn("event_log_table", F.lit(event_table or "none")).withColumn("checked_at", F.current_timestamp())
readiness_df.write.format("delta").mode("overwrite").saveAsTable(READINESS_FQ)
display(spark.table(READINESS_FQ))
assert event_table is not None, "At least one pipeline_events table should be readable"
assert spark.table(READINESS_FQ).filter("status = 'CHECK'").count() == 0, "Resolve CHECK items before migrating"
print("sdp_migration_readiness written cleanly!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - **Standalone declarative tables** are a fast way to publish an ad-hoc MV or ST from a notebook on Serverless. Use a pipeline when you need `private=True`, schedules, or the `REFRESH` statement.
# MAGIC - **`import_checkpoint`** lets a Structured Streaming job move into SDP and continue from its last committed offset, so the migration does not reprocess history.
# MAGIC - **Versionless pipelines and target freshness** keep runtime upgrades automatic and make the latency goal explicit per table.
# MAGIC - **Maintenance windows** protect continuous pipelines from interfering with peak hours.
# MAGIC - **DLT-META** turns one metadata table into many pipeline definitions, so onboarding a new source is a data change, not a code change.
# MAGIC - **Event log**: `system.lakeflow.pipeline_events` is the GA table; `system.lakeflow_pipeline_events_preview.pipeline_events` is the preview schema. Use whichever your workspace exposes.
