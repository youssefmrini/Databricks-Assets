# Databricks notebook source
# DBTITLE 1,01 — Synthetic Multi-Workspace Perimeter & Policy Data Generator
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Multi-Workspace Perimeter & Serverless Access Telemetry
# MAGIC Creates parameterized Unity Catalog Delta tables representing a realistic multi-workspace Databricks architecture (with IP access lists, front-end PrivateLink, and serverless egress controls) used by **`Cross-Workspace Access for Serverless Workloads.py`**.
# MAGIC
# MAGIC - **100% synthetic data** (`ws-ingest-prod`, `ws-analytics-prod`, `ws-ml-staging`, `ws-external-partner` — zero real workspace IDs or PII)
# MAGIC - **Idempotent:** safe to re-run at any time on Databricks Serverless compute

# COMMAND ----------

# DBTITLE 1,1. Configure parameters
import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "cross_workspace_access", "Schema Name")
dbutils.widgets.text("managed_location", "", "Optional Managed Location URI (blank = workspace default)")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
MANAGED_LOCATION = dbutils.widgets.get("managed_location").strip()

for parameter_name, parameter_value in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", parameter_value):
        raise ValueError(f"{parameter_name} must be a simple SQL identifier")
if any(character in MANAGED_LOCATION for character in ["'", "\\", "\n", "\r", "\x00"]):
    raise ValueError("managed_location contains unsupported SQL literal characters")

print(f"Catalog: {CATALOG} | Schema: {SCHEMA}")

# COMMAND ----------

# DBTITLE 1,2. Ensure Unity Catalog catalog & schema exist
try:
    if MANAGED_LOCATION:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}` MANAGED LOCATION '{MANAGED_LOCATION}'")
    else:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")
except Exception as ex:
    # Existing catalog without CREATE CATALOG privilege — verify it is accessible
    spark.sql(f"DESCRIBE CATALOG `{CATALOG}`")
    print(f"Using existing catalog `{CATALOG}` ({ex.__class__.__name__})")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
print(f"Verified schema: {CATALOG}.{SCHEMA}")

# COMMAND ----------

# DBTITLE 1,3. Populate synthetic workspace perimeters, cross-workspace policies & serverless call events
from datetime import datetime, timedelta, timezone
from pyspark.sql import Row
from pyspark.sql.types import BooleanType, StringType, StructField, StructType, TimestampType

perimeters_schema = StructType([
    StructField("workspace_id", StringType(), False),
    StructField("workspace_name", StringType(), False),
    StructField("ip_access_list_enabled", BooleanType(), False),
    StructField("frontend_privatelink", BooleanType(), False),
    StructField("serverless_egress_control", BooleanType(), False),
])

perimeters = [
    Row("ws-1001", "ws-ingest-prod", True, True, True),
    Row("ws-1002", "ws-analytics-prod", True, True, True),
    Row("ws-1003", "ws-ml-staging", True, False, True),
    Row("ws-1004", "ws-sandbox-unapproved", False, False, False),
]

policies_schema = StructType([
    StructField("source_workspace_id", StringType(), False),
    StructField("target_workspace_id", StringType(), False),
    StructField("source_egress_allows_target", BooleanType(), False),
    StructField("target_ingress_allows_source", BooleanType(), False),
    StructField("direction_note", StringType(), False),
])

# Databricks cross-workspace access is strictly ONE-WAY and requires BOTH gates:
#   Gate 1 (Source): source serverless egress policy allows the target workspace
#   Gate 2 (Target): target workspace ingress policy allows the source workspace
policies = [
    Row("ws-1001", "ws-1002", True, True, "Approved one-way ETL -> Analytics serverless call"),
    Row("ws-1002", "ws-1001", False, False, "Reverse direction NOT automatically allowed (one-way policy)"),
    Row("ws-1001", "ws-1003", True, False, "Source allows target, but Target ingress blocks source"),
    Row("ws-1003", "ws-1002", False, True, "Target allows source, but Source egress blocks target"),
    Row("ws-1004", "ws-1002", False, False, "Unapproved sandbox blocked at both gates"),
]

base_ts = datetime(2026, 12, 30, 9, 0, 0, tzinfo=timezone.utc)
events_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_time", TimestampType(), False),
    StructField("source_workspace_id", StringType(), False),
    StructField("target_workspace_id", StringType(), False),
    StructField("workload_type", StringType(), False),
    StructField("api_endpoint", StringType(), False),
])

events = [
    Row("evt-001", base_ts + timedelta(minutes=1), "ws-1001", "ws-1002", "Serverless Job", "/api/2.0/sql/statements"),
    Row("evt-002", base_ts + timedelta(minutes=3), "ws-1001", "ws-1002", "Lakeflow Pipeline", "/api/2.1/jobs/run-now"),
    Row("evt-003", base_ts + timedelta(minutes=5), "ws-1002", "ws-1001", "Serverless Notebook", "/api/2.0/sql/statements"),
    Row("evt-004", base_ts + timedelta(minutes=7), "ws-1001", "ws-1003", "Model Serving", "/serving-endpoints/predict"),
    Row("evt-005", base_ts + timedelta(minutes=9), "ws-1003", "ws-1002", "Serverless Notebook", "/api/2.0/workspace/list"),
    Row("evt-006", base_ts + timedelta(minutes=11), "ws-1004", "ws-1002", "Serverless Job", "/api/2.0/sql/statements"),
]

spark.createDataFrame(perimeters, perimeters_schema).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.workspace_perimeters")
spark.createDataFrame(policies, policies_schema).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.cross_workspace_access_policies")
spark.createDataFrame(events, events_schema).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.serverless_access_events")

print("Synthetic Delta tables populated cleanly:")
for t in ["workspace_perimeters", "cross_workspace_access_policies", "serverless_access_events"]:
    c = spark.table(f"`{CATALOG}`.`{SCHEMA}`.{t}").count()
    print(f"  - {CATALOG}.{SCHEMA}.{t}: {c} rows")
