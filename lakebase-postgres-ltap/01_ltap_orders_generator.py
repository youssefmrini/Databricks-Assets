# Databricks notebook source
# DBTITLE 1,01 — Synthetic Operational OLTP Dataset for Lakebase LTAP Pattern
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Operational OLTP Orders (`youssef_demo.lakebase_postgres_ltap`)
# MAGIC Models operational app state synced between **Lakebase Serverless Postgres** (low-latency OLTP) and **Unity Catalog Delta Lake** (high-throughput OLAP / LTAP analytics).

# COMMAND ----------

import re
from datetime import datetime, timedelta, timezone
from pyspark.sql import Row

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakebase_postgres_ltap", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
base = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)
rows = [
    Row(f"TX-{i:04d}", f"app-user-{i % 15:02d}", ["CHECKOUT", "REFUND", "SUBSCRIPTION"][i % 3],
        float(round(19.99 + (i * 11) % 300, 2)), "COMMITTED", base + timedelta(seconds=i * 30))
    for i in range(1, 51)
]
spark.createDataFrame(rows, ["tx_id", "user_id", "tx_type", "amount_usd", "pg_state", "committed_at"]).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.oltp_orders_snapshot")
print(f"Populated 50 operational OLTP rows in `{CATALOG}`.`{SCHEMA}`.oltp_orders_snapshot")
