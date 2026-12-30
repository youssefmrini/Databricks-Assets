# Databricks notebook source
# DBTITLE 1,01 — Synthetic Logistics Dataset for Managed Iceberg & UniForm
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Logistics Table (`youssef_demo.managed_iceberg_unity_catalog`)
# MAGIC Creates a Unity Catalog managed table configured for **Delta Lake + Apache Iceberg interoperability (UniForm / Managed Iceberg)** with zero data duplication.

# COMMAND ----------

import re
from datetime import date, timedelta
from pyspark.sql import Row

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "managed_iceberg_unity_catalog", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.shipments_iceberg_uniform (
  shipment_id STRING,
  region STRING,
  carrier STRING,
  weight_kg DOUBLE,
  ship_date DATE
) USING DELTA
TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg'
)
""")
base = date(2026, 12, 1)
rows = [
    Row(f"SHP-{i:04d}", ["EMEA", "NA", "APAC"][i % 3], ["DHL", "FedEx", "UPS"][i % 3], float(2.5 + (i % 15)), base + timedelta(days=i % 25))
    for i in range(1, 61)
]
spark.createDataFrame(rows, ["shipment_id", "region", "carrier", "weight_kg", "ship_date"]).write.mode("append").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.shipments_iceberg_uniform")
print(f"Created Iceberg-compatible table `{CATALOG}`.`{SCHEMA}`.shipments_iceberg_uniform (60 rows)")
