# Databricks notebook source
# DBTITLE 1,99 — Cleanup Lakeflow Jobs Getting-Started Schema & Volume
# MAGIC %md
# MAGIC # 99 · Cleanup (`youssef_demo.lakeflow_jobs_getting_started`)
# MAGIC Drops all demo tables, volumes, and the schema created by `00_setup_sample_data.py` through `05_modular_orchestration_runjob_sql_dbt.py`.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"DROP SCHEMA IF EXISTS `{CATALOG}`.`{SCHEMA}` CASCADE")
print(f"Dropped schema `{CATALOG}`.`{SCHEMA}` CASCADE cleanly.")
