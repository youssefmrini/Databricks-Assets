# Databricks notebook source
# MAGIC %md
# MAGIC # Clean up: remove only the marked demo schema
# MAGIC Published event logs and all demo tables are inside this schema. Bundle destruction removes pipelines and jobs afterward. An unmarked schema is never dropped.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_data_quality_expectations")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value) for value in (catalog, schema)), "Use plain identifiers"
namespace = f"{catalog}.{schema}"
if not spark.catalog.databaseExists(namespace):
    print("Nothing to clean")
else:
    properties = dict(spark.sql("DESCRIBE SCHEMA EXTENDED IDENTIFIER(:namespace)",
                               {"namespace": namespace}).toLocalIterator())
    assert "(demo,ldp-data-quality-expectations)" in (properties.get("Properties") or ""), "Refusing to drop an unmarked schema"
    spark.sql("DROP SCHEMA IDENTIFIER(:namespace) CASCADE", {"namespace": namespace})
    print("Dropped the demo schema and its contents")
