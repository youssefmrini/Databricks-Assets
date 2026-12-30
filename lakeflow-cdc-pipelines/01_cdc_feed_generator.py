# Databricks notebook source
# DBTITLE 1,01 — Synthetic CDC Change Feed Generator (INSERT / UPDATE / DELETE + Bad Upstream Batch)
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic CDC Feed (`youssef_demo.lakeflow_cdc_pipelines`)
# MAGIC Creates realistic upstream CDC events (`INSERT`, `UPDATE`, `DELETE`) plus a late/corrected batch to demonstrate surgical **CDC repair without a full refresh** and **target freshness SLA monitoring**.

# COMMAND ----------

import re
from datetime import datetime, timedelta, timezone
from pyspark.sql import Row

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_cdc_pipelines", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
base = datetime(2026, 12, 28, 10, 0, 0, tzinfo=timezone.utc)
rows = [
    Row(1, "C-101", "Alice", "Starter", "INSERT", base),
    Row(2, "C-102", "Bob", "Growth", "INSERT", base + timedelta(minutes=2)),
    Row(3, "C-103", "Carla", "Enterprise", "INSERT", base + timedelta(minutes=4)),
    Row(4, "C-101", "Alice", "Enterprise", "UPDATE", base + timedelta(minutes=10)),
    Row(5, "C-102", "Bob", "Growth", "DELETE", base + timedelta(minutes=15)),
    # Surgical correction event (replaces bad upstream record without full refresh!)
    Row(6, "C-103", "Carla-Fixed", "Enterprise", "UPDATE", base + timedelta(minutes=22)),
]
spark.createDataFrame(rows, ["seq_num", "customer_id", "customer_name", "plan_tier", "op", "commit_ts"]).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.cdc_changes_raw")
print(f"Seeded 6 synthetic CDC events in `{CATALOG}`.`{SCHEMA}`.cdc_changes_raw")
