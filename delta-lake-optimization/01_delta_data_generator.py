# Databricks notebook source
# DBTITLE 1,01 — Synthetic Delta Lake Orders & Events Generator
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Delta Lake Tables (`youssef_demo.delta_lake_optimization`)
# MAGIC Creates realistic synthetic tables to demonstrate **Liquid Clustering (`CLUSTER BY AUTO`)**, **OPTIMIZE DRY RUN**, **Deletion Vectors / Efficient Column Updates**, **Auto-TTL retention**, and **Atomic `REPLACE USING`**.

# COMMAND ----------

import re
from datetime import datetime, timedelta, timezone
from pyspark.sql import Row

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "delta_lake_optimization", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")

base = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
rows = [
    Row(order_id=i, customer_id=f"cust-{i % 25:03d}", region=["EMEA", "NA", "APAC"][i % 3],
        status=["OPEN", "SHIPPED", "CLOSED"][(i // 3) % 3], amount=float(50 + (i * 17) % 500),
        order_date=(base + timedelta(days=i % 28)).date())
    for i in range(1, 201)
]
spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.orders_liquid")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.events_ttl (
  event_id BIGINT,
  event_type STRING,
  event_ts TIMESTAMP
) USING DELTA
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days'
)
""")
ev_rows = [Row(event_id=i, event_type=["click", "view", "checkout"][i % 3], event_ts=base + timedelta(hours=i)) for i in range(1, 101)]
spark.createDataFrame(ev_rows).write.mode("append").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.events_ttl")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.daily_kpis_replace (
  kpi_date DATE,
  region STRING,
  total_revenue DOUBLE
) USING DELTA
""")
print(f"Seeded synthetic Delta tables in `{CATALOG}`.`{SCHEMA}`")
