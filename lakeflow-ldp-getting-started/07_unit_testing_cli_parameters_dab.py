# Databricks notebook source
# DBTITLE 1,07 — LDP Unit Testing (TestPipeline + pytest), CLI CI/CD, Parameters & Convert to DAB
# MAGIC %md
# MAGIC # 07 · Unit Testing (`TestPipeline`), CLI CI/CD (`databricks pipelines test`), Parameters & Convert to DAB
# MAGIC
# MAGIC **Why It's Useful:** Catch broken transformations **before** they touch production tables using **`pyspark.pipelines.testing.TestPipeline`**, **`test_spark`**, and **`mock_cloud_path`**, gate pull requests in CI/CD with **`databricks pipelines test --junit-xml`**, parameterize datasets cleanly via `spark.conf.get(...)` / `'${param}'`, and convert UI pipelines into Git-managed bundles with `databricks bundle generate pipeline`.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Unit testing pipelines](https://docs.databricks.com/aws/en/ldp/unit-testing)
# MAGIC - [Run pipeline tests from the CLI](https://docs.databricks.com/aws/en/ldp/unit-testing-cli)
# MAGIC - [Use parameters with pipelines](https://docs.databricks.com/aws/en/ldp/parameters)
# MAGIC - [Convert a pipeline into a bundle project](https://docs.databricks.com/aws/en/ldp/convert-to-dab)

# COMMAND ----------

import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Pure transformation unit-test verification matching `tests/test_ldp_pipeline.py`
def clean_orders_transform(df):
    return df.filter((F.col("customer_id").isNotNull()) & (F.col("amount_usd") > 0))

sample_in = spark.createDataFrame([
    ("O-1", "C-1", 120.0),
    ("O-2", None, 90.0),
    ("O-3", "C-3", -15.0),
    ("O-4", "C-4", 250.0),
], ["order_id", "customer_id", "amount_usd"])

cleaned = clean_orders_transform(sample_in)
assert cleaned.count() == 2
assert {r["order_id"] for r in cleaned.collect()} == {"O-1", "O-4"}
display(cleaned)
print("Unit test assertion passed! See ./tests/test_ldp_pipeline.py for the full TestPipeline pytest suite.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verified CI/CD CLI Commands
# MAGIC ```bash
# MAGIC # 1. Convert an existing UI pipeline into a Declarative Automation Bundle
# MAGIC databricks bundle init
# MAGIC databricks bundle generate pipeline --existing-pipeline-id <pipeline-id>
# MAGIC databricks bundle deployment bind <pipeline-name> <pipeline-id>
# MAGIC
# MAGIC # 2. Deploy to CI and execute pytest unit tests with JUnit XML gating
# MAGIC databricks pipelines deploy --target ci
# MAGIC databricks pipelines test orders --target ci --timeout 45m --junit-xml test-results.xml
# MAGIC ```
