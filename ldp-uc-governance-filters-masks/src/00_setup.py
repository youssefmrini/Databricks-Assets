# Databricks notebook source
# MAGIC %md
# MAGIC # Setup
# MAGIC Creates the schema, empty Delta tables, and SQL policy functions. Safe to rerun.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_uc_governance_filters_masks")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"\w+", x) for x in (catalog, schema)), "use plain catalog and schema names"

# The marker proves this demo owns the schema. Cleanup checks it before dropping anything.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} WITH DBPROPERTIES ('demo' = 'ldp-uc-governance-filters-masks')")
info = {r[0]: r[1] for r in spark.sql(f"DESCRIBE SCHEMA EXTENDED {catalog}.{schema}").collect()}
assert "(demo,ldp-uc-governance-filters-masks)" in (info.get("Properties") or ""), f"{catalog}.{schema} exists and is not from this demo. Pick another schema."
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the source and role mapping before the pipeline
# MAGIC Nothing to enable. [Unity Catalog pipelines](https://docs.databricks.com/aws/en/ldp/unity-catalog) can call existing SQL functions but cannot create them. Setup creates the functions outside the pipeline. Keep this mapping table unfiltered to avoid policy dependencies on protected tables.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS orders_raw (
# MAGIC   order_id BIGINT,
# MAGIC   region STRING COMMENT 'NULL tests fail-closed regional access',
# MAGIC   email STRING COMMENT 'Synthetic addresses; NULL tests mask preservation',
# MAGIC   amount DECIMAL(12,2)
# MAGIC ) USING DELTA COMMENT 'Synthetic orders before pipeline governance';
# MAGIC CREATE TABLE IF NOT EXISTS entitlements (
# MAGIC   principal STRING COMMENT 'Session identity; never display this field',
# MAGIC   region STRING COMMENT 'A region code, or * for all regions',
# MAGIC   sees_pii BOOLEAN COMMENT 'Whether the simulated role can read email values'
# MAGIC ) USING DELTA COMMENT 'Mutable single-identity role simulation, not production authorization';
# MAGIC MERGE INTO entitlements AS target
# MAGIC USING (SELECT session_user() AS principal) AS source
# MAGIC ON target.principal = source.principal
# MAGIC WHEN MATCHED THEN UPDATE SET region = '*', sees_pii = true
# MAGIC WHEN NOT MATCHED THEN INSERT (principal, region, sees_pii)
# MAGIC   VALUES (source.principal, '*', true);
# MAGIC SELECT table_name, comment FROM information_schema.tables
# MAGIC WHERE table_catalog = current_catalog() AND table_schema = current_schema()
# MAGIC   AND table_name IN ('orders_raw', 'entitlements');

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deny unmatched regions and preserve NULL email values
# MAGIC [Mapping-table functions](https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/manually-apply) inspect `session_user()` at invocation. The wildcard permits the steward to see every row, including NULL regions. A regional role cannot match NULL. A missing entitlement grants nothing.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE FUNCTION {catalog}.{schema}.can_see_region(region STRING)
RETURNS BOOLEAN
COMMENT 'Allow only mapped regions; wildcard grants all rows'
RETURN EXISTS (
  SELECT 1 FROM (
    SELECT principal, region AS allowed_region FROM {catalog}.{schema}.entitlements
  ) AS access
  WHERE access.principal = session_user()
    AND (access.allowed_region = '*' OR access.allowed_region = region)
)
""")
spark.sql(f"""
CREATE OR REPLACE FUNCTION {catalog}.{schema}.mask_email(email STRING)
RETURNS STRING
COMMENT 'Preserve NULL; reveal email only to a mapped PII reader'
RETURN CASE
  WHEN email IS NULL THEN NULL
  WHEN EXISTS (SELECT 1 FROM {catalog}.{schema}.entitlements
               WHERE principal = session_user() AND sees_pii = true) THEN email
  ELSE '***@example.com'
END
""")
display(spark.sql("SELECT can_see_region('EMEA') AS region_allowed, mask_email(NULL) AS null_email"))
