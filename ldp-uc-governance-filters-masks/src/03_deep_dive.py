# Databricks notebook source
# MAGIC %md
# MAGIC # Deep dive: govern each published table
# MAGIC Audit policy attachment, owner-context refreshes, downstream exposure, and storage metadata. Reset the source and fully refresh first so a prior run cannot change the comparison. Later updates use unchanged source data. Restore steward rights after each role simulation; the restricted-owner refresh is the deliberate exception.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./pipeline_helper

# COMMAND ----------

# MAGIC %md
# MAGIC ## The policy is in CREATE, and metadata records it
# MAGIC [Audit attachments](https://docs.databricks.com/aws/en/ldp/unity-catalog) through `information_schema.row_filters` and `column_masks`. Unqualified policy functions resolve in the pipeline's default catalog and schema. Each update reruns the SQL definition, restoring its declared policies.

# COMMAND ----------

act_as("*", True)
run_update(full_refresh=True)
display(policy_metadata("row_filters"))
display(policy_metadata("column_masks"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## The refresh runs as the owner
# MAGIC [Refresh uses the owner's context](https://docs.databricks.com/aws/en/ldp/unity-catalog). With an EMEA-only owner, the update completes with no error. The aggregate contains only EMEA and one distinct masked email. Restoring steward rights and updating recovers every region without new source rows.

# COMMAND ----------

try:
    act_as("EMEA", False)
    run_update()
    display(spark.sql("SELECT * FROM revenue_by_region ORDER BY region"))
finally:
    act_as("*", True)
    run_update()
display(spark.sql("SELECT * FROM revenue_by_region ORDER BY region"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A downstream table does not inherit the policy
# MAGIC A table-level policy belongs to its table, not its descendants. After the steward refresh, the EMEA analyst sees every aggregate region, including the NULL group. `orders_governed` remains filtered. Protect each published table, or withhold `SELECT` on unprotected outputs and sources.

# COMMAND ----------

try:
    act_as("EMEA", False)
    display(spark.sql("SELECT * FROM revenue_by_region ORDER BY region"))
    display(spark.sql("SELECT order_id, region, email, amount FROM orders_governed ORDER BY order_id"))
finally:
    act_as("*", True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clustering works as usual, time travel does not
# MAGIC [Liquid clustering](https://docs.databricks.com/aws/en/tables/clustering) works with the filter and mask. The table uses Delta format and clusters by region. [Time travel is unsupported](https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/) on governed tables and raises `AnalysisException` with condition `ROW_LEVEL_SECURITY_COLUMN_MASK_FEATURE_NOT_SUPPORTED.TIME_TRAVEL`.

# COMMAND ----------

display(spark.sql("DESCRIBE DETAIL orders_governed").select("format", "clusteringColumns"))

from pyspark.errors import AnalysisException

try:
    spark.sql("SELECT * FROM orders_governed VERSION AS OF 0").collect()
except AnalysisException as error:
    assert error.getCondition() == "ROW_LEVEL_SECURITY_COLUMN_MASK_FEATURE_NOT_SUPPORTED.TIME_TRAVEL"
    print(error.getCondition())
else:
    raise AssertionError("Expected governed-table time travel to be rejected")
finally:
    act_as("*", True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## A filter dropped by hand comes back on the next update
# MAGIC [`ALTER STREAMING TABLE orders_governed DROP ROW FILTER`](https://docs.databricks.com/aws/en/ldp/using-alter-sql) exposes all regions while emails stay masked. Updates rerun the SQL definition, undoing manual changes. To remove a policy safely, delete its clause from the definition, then run `ALTER STREAMING TABLE ... DROP ROW FILTER` (or `ALTER COLUMN ... DROP MASK`).

# COMMAND ----------

try:
    spark.sql("ALTER STREAMING TABLE orders_governed DROP ROW FILTER")
    act_as("EMEA", False)
    display(spark.sql("SELECT region, count(*) AS orders FROM orders_governed GROUP BY region ORDER BY region"))
finally:
    act_as("*", True)
    run_update()
try:
    act_as("EMEA", False)
    display(spark.sql("SELECT order_id, region, email, amount FROM orders_governed ORDER BY order_id"))
finally:
    act_as("*", True)
display(policy_metadata("row_filters"))
