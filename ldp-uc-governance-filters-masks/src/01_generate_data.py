# Databricks notebook source
# MAGIC %md
# MAGIC # Generate data
# MAGIC Reset 90 deterministic orders and the current identity's simulated steward entitlement. All addresses use example.com. Setup is safe on an existing marked schema.

# COMMAND ----------

# MAGIC %run ./pipeline_helper

# COMMAND ----------

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_uc_governance_filters_masks")
validate_pipeline()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset the source, including both NULL edge cases
# MAGIC Orders span EMEA, AMER, and APAC. Order 90 has a NULL region. Order 88 is EMEA with a NULL email. There are 30 EMEA orders. A streaming source must be append-only, so rewriting `orders_raw` is why each notebook then runs a full refresh.

# COMMAND ----------

# MAGIC %run ./00_setup

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE orders_raw
# MAGIC SELECT id + 1 AS order_id,
# MAGIC   CASE WHEN id = 89 THEN NULL
# MAGIC     ELSE element_at(array('EMEA', 'AMER', 'APAC'), cast(id % 3 AS INT) + 1) END AS region,
# MAGIC   CASE WHEN id = 87 THEN NULL
# MAGIC     ELSE concat('order-', cast(id + 1 AS STRING), '@example.com') END AS email,
# MAGIC   cast((id + 1) * 10 AS DECIMAL(12,2)) AS amount
# MAGIC FROM range(90);
# MAGIC SELECT order_id, region, email, amount FROM orders_raw ORDER BY order_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset the single-identity role simulation
# MAGIC This is a disposable teaching fixture. The same identity deploys the pipeline and runs the notebooks; rewriting its entitlement changes both query and refresh context. Do not grant analysts write access to production entitlements.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE entitlements SELECT session_user(), '*', true;
# MAGIC SELECT region, sees_pii FROM entitlements WHERE principal = session_user();
