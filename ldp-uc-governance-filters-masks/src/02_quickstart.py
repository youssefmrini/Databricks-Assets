# Databricks notebook source
# MAGIC %md
# MAGIC # Quickstart: publish orders with regional privacy
# MAGIC Compare open and governed orders. One identity simulates every role. A refresh evaluates the policy as the pipeline owner; a query evaluates it as the person who runs it. In production, use a service principal and account groups (`is_account_group_member`). The notebook resets data and fully refreshes the pipeline before comparing access.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./pipeline_helper

# COMMAND ----------

# MAGIC %md
# MAGIC ## A pipeline table without a policy shows everything
# MAGIC Refresh as the unrestricted owner, then switch the entitlement to EMEA without PII. `orders_open` still reveals every region and original email. [Refresh and query contexts differ](https://docs.databricks.com/aws/en/ldp/unity-catalog).

# COMMAND ----------

act_as("*", True)
run_update(full_refresh=True)
try:
    act_as("EMEA", False)
    display(spark.sql("SELECT order_id, region, email, amount FROM orders_open ORDER BY order_id"))
finally:
    act_as("*", True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The same rows, with the policy in the definition
# MAGIC The EMEA analyst sees only EMEA with masked non-NULL emails. The NULL region is hidden; NULL email stays NULL. The steward sees all original rows. Unqualified policy functions resolve in the pipeline's default catalog and schema.

# COMMAND ----------

try:
    act_as("EMEA", False)
    display(spark.sql("SELECT order_id, region, email, amount FROM orders_governed ORDER BY order_id"))
finally:
    act_as("*", True)

# COMMAND ----------

act_as("*", True)
display(spark.sql("SELECT order_id, region, email, amount FROM orders_governed ORDER BY order_id"))
