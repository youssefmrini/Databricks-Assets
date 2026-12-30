# Databricks notebook source
# DBTITLE 1,01 — Synthetic Sales Fact Generator for Metric Views
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Sales Fact Table (`youssef_demo.metric_views_semantic_layer`)
# MAGIC Creates a clean star-schema sales fact table used to define governed **Unity Catalog Metric Views** (consistent KPIs across SQL, AI/BI Dashboards, Genie, and Power BI).

# COMMAND ----------

import re
from datetime import date, timedelta
from pyspark.sql import Row

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "metric_views_semantic_layer", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
base = date(2026, 10, 1)
rows = [
    Row(order_id=f"S-{i:04d}", order_date=base + timedelta(days=i % 90),
        region=["EMEA", "NA", "APAC"][i % 3], product_line=["Lakeflow", "DBSQL", "MosaicAI", "Lakebase"][i % 4],
        revenue=float(120 + (i * 29) % 900), cost=float(45 + (i * 11) % 300),
        customer_id=f"C-{i % 30:03d}")
    for i in range(1, 181)
]
spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.sales_fact")
print(f"Seeded {len(rows)} rows into `{CATALOG}`.`{SCHEMA}`.sales_fact")
