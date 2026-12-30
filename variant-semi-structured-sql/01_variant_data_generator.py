# Databricks notebook source
# DBTITLE 1,01 — Synthetic Nested JSON Webhook Generator for VARIANT
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Semi-Structured Webhook Payloads (`youssef_demo.variant_semi_structured_sql`)
# MAGIC Populates realistic evolving JSON webhook payloads stored natively as Databricks `VARIANT` columns (zero rigid upfront schema required).

# COMMAND ----------

import json, re
from pyspark.sql import Row

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "variant_semi_structured_sql", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.raw_webhook_events (
  event_id STRING,
  payload VARIANT
) USING DELTA
""")

payloads = [
    ("wh-001", {"type": "order.created", "region": "EMEA", "customer": {"tier": "enterprise", "seats": 120}, "items": [{"sku": "DBX-SQL", "qty": 2, "price": 450.0}, {"sku": "DBX-ML", "qty": 1, "price": 800.0}]}),
    ("wh-002", {"type": "order.created", "region": "NA", "customer": {"tier": "growth", "seats": 35}, "items": [{"sku": "DBX-LAKEBASE", "qty": 3, "price": 220.0}]}),
    ("wh-003", {"type": "usage.alert", "region": "APAC", "customer": {"tier": "enterprise", "seats": 240}, "threshold_pct": 85, "items": []}),
    ("wh-004", {"type": "order.created", "region": "EMEA", "customer": {"tier": "starter", "seats": 10}, "items": [{"sku": "DBX-APPS", "qty": 1, "price": 150.0}]}),
]
for eid, obj in payloads:
    raw_json = json.dumps(obj).replace("'", "''")
    spark.sql(f"INSERT INTO `{CATALOG}`.`{SCHEMA}`.raw_webhook_events VALUES ('{eid}', parse_json('{raw_json}'))")

print(f"Populated {len(payloads)} VARIANT webhook rows in `{CATALOG}`.`{SCHEMA}`.raw_webhook_events")
