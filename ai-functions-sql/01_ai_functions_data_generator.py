# Databricks notebook source
# DBTITLE 1,01 — Synthetic Support Tickets & KPI Time Series for AI Functions
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Support Tickets & KPI Series (`youssef_demo.ai_functions_sql`)
# MAGIC Creates synthetic customer feedback rows and daily metric time-series data to showcase **Databricks SQL AI Functions** (`ai_classify`, `ai_extract`, `ai_forecast`, `ai_top_drivers`, and cost tracking via `system.billing.usage`).

# COMMAND ----------

import re
from datetime import date, timedelta
from pyspark.sql import Row

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "ai_functions_sql", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")

tickets = [
    Row("T-001", "EMEA", "Lakeflow Jobs ran 3x faster after switching to Serverless compute!"),
    Row("T-002", "NA", "Need help configuring Unity Catalog ABAC column masks on our analytics views."),
    Row("T-003", "APAC", "Delta Lake Liquid Clustering cut our nightly MERGE latency by 60%."),
    Row("T-004", "EMEA", "Having timeout errors connecting our legacy JDBC driver with OAuth M2M."),
    Row("T-005", "NA", "Databricks Apps with Lakebase Postgres deployed in under 2 minutes."),
]
spark.createDataFrame(tickets, ["ticket_id", "region", "message"]).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.support_tickets_raw")

base = date(2026, 10, 1)
ts_rows = [
    Row(metric_date=base + timedelta(days=i), region="EMEA" if i % 2 == 0 else "NA",
        daily_queries=float(1000 + i * 18 + (i % 7) * 40))
    for i in range(60)
]
spark.createDataFrame(ts_rows).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.daily_kpi_timeseries")
print(f"Seeded synthetic AI Functions datasets in `{CATALOG}`.`{SCHEMA}`")
