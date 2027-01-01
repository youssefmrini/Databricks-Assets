# Databricks notebook source
# MAGIC %md
# MAGIC # Clean up
# MAGIC Drops the demo schema and all four demo tables, only if this demo created it. `demo.sh clean` then destroys the bundle's pipeline, jobs, and workspace files.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_auto_cdc_scd1_scd2")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"\w+", x) for x in (catalog, schema)), "use plain catalog and schema names"

if not spark.catalog.databaseExists(f"{catalog}.{schema}"):
    print("Nothing to clean")
else:
    info = {r[0]: r[1] for r in spark.sql(f"DESCRIBE SCHEMA EXTENDED {catalog}.{schema}").collect()}
    assert "(demo,ldp-auto-cdc-scd1-scd2)" in (info.get("Properties") or ""), f"Refusing to drop {catalog}.{schema}: not created by this demo"
    spark.sql(f"DROP SCHEMA {catalog}.{schema} CASCADE")
    print(f"Dropped {catalog}.{schema}")
