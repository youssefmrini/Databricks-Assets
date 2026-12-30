# Databricks notebook source
# DBTITLE 1,01 — Synthetic Lakeflow Jobs & Pipeline Cost Events Generator
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Lakeflow Job & Pipeline Telemetry (`youssef_demo.lakeflow_jobs_dabs_observability`)
# MAGIC Populates realistic multi-trigger Lakeflow Job run telemetry + pipeline DBU cost events for observability, SLA monitoring, and task-repair drills.

# COMMAND ----------

import re
from datetime import datetime, timedelta, timezone
from pyspark.sql import Row

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_dabs_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
base = datetime(2026, 12, 20, 6, 0, 0, tzinfo=timezone.utc)
rows = [
    Row(f"run-{i:03d}", ["bronze_ingest", "silver_cdc", "gold_kpis"][i % 3],
        ["FILE_ARRIVAL", "TABLE_UPDATE", "CRON_SCHEDULE"][i % 3],
        "FAILED" if i in (7, 19) else "SUCCEEDED",
        int(45 + (i * 13) % 240), float(round(0.4 + (i % 7) * 0.35, 2)),
        base + timedelta(hours=i * 6))
    for i in range(1, 31)
]
spark.createDataFrame(rows, ["run_id", "pipeline_name", "trigger_type", "result_state", "duration_sec", "dbus_consumed", "started_at"]).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.pipeline_run_events")
print(f"Populated 30 synthetic Lakeflow run events in `{CATALOG}`.`{SCHEMA}`.pipeline_run_events")
