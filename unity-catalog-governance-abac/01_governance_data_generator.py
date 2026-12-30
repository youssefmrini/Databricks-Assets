# Databricks notebook source
# DBTITLE 1,01 — Synthetic Customer PII Dataset for Unity Catalog Governance & ABAC
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Customer Table (`youssef_demo.unity_catalog_governance_abac`)
# MAGIC Creates 100% synthetic customer records with tagged PII columns (`email`, `region`, `credit_score`) to showcase **Unity Catalog column masking, row-level security, governed views, `UNDROP TABLE`, and lineage**.

# COMMAND ----------

import re
from pyspark.sql import Row

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_catalog_governance_abac", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
rows = [
    Row(customer_id=101, full_name="Alice Martin", email="alice@example.invalid", region="EMEA", credit_score=760),
    Row(customer_id=102, full_name="Bob Chen", email="bob@example.invalid", region="APAC", credit_score=710),
    Row(customer_id=103, full_name="Carla Diaz", email="carla@example.invalid", region="NA", credit_score=805),
    Row(customer_id=104, full_name="David Rossi", email="david@example.invalid", region="EMEA", credit_score=690),
]
spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.customers_pii")
spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.temp_undrop_test")
print(f"Seeded synthetic governance tables in `{CATALOG}`.`{SCHEMA}`")
