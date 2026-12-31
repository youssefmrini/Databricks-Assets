# Databricks notebook source
# DBTITLE 1,99 — Cleanup Lakeflow LDP Getting-Started Schema & Volume
# MAGIC %md
# MAGIC # 99 · Cleanup (`youssef_demo.lakeflow_ldp_getting_started`)
# MAGIC Drops all tables, streaming tables, materialized views, volumes, and the schema created by this LDP getting-started showcase.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"DROP SCHEMA IF EXISTS `{CATALOG}`.`{SCHEMA}` CASCADE")
print(f"Dropped schema `{CATALOG}`.`{SCHEMA}` CASCADE cleanly.")
