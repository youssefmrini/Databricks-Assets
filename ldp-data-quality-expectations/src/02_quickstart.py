# Databricks notebook source
# MAGIC %md
# MAGIC # Quickstart: trust the order revenue input
# MAGIC A mobile release broke the shop's data contract. Compare a silent revenue query with measured warnings and row rejection. The next cells reset input and load pipeline helpers so this walkthrough works independently after setup.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./helpers

# COMMAND ----------

# MAGIC %md
# MAGIC ## The revenue query succeeds on broken orders
# MAGIC SUM ignores NULL amounts and negative amounts reduce revenue. Neither behavior reports a quality failure. Count the hidden problems alongside the report.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS orders, sum(amount) AS reported_revenue,
# MAGIC   count_if(amount IS NULL) AS null_amounts,
# MAGIC   count_if(amount < 0) AS negative_amounts,
# MAGIC   count_if(customer_id IS NULL) AS missing_customers,
# MAGIC   count_if(NOT coalesce(amount > 0 AND customer_id IS NOT NULL, false)) AS bad_orders
# MAGIC FROM raw_orders;

# COMMAND ----------

# MAGIC %md
# MAGIC ## One declaration measures; another rejects
# MAGIC [order_quality.sql](./pipelines/order_quality.sql) declares both rules twice: plain EXPECT retains rows; ON VIOLATION DROP ROW removes invalid rows. [Action syntax](https://docs.databricks.com/aws/en/ldp/expectations#retain). Run a full refresh to evaluate this fresh input.

# COMMAND ----------

quality_run = start(quality_name)
assert finish(quality_run) == "COMPLETED", "Quality pipeline must complete"
print("Both quality policies evaluated the same synthetic source")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Revenue now comes with a quality decision
# MAGIC Warn retains all 1,000 orders; drop publishes 960. Revenue differs because drop excludes negative amounts and missing customers. Event-log metrics identify the failing rules, including NULL amounts that fail `amount > 0`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'raw_orders' AS dataset, count(*) AS orders, sum(amount) AS revenue FROM raw_orders
# MAGIC UNION ALL
# MAGIC SELECT 'orders_warn', count(*), sum(amount) FROM orders_warn
# MAGIC UNION ALL
# MAGIC SELECT 'orders_clean', count(*), sum(amount) FROM orders_clean
# MAGIC ORDER BY dataset;

# COMMAND ----------

display(metrics(quality_run[1]).where("dataset IN ('orders_warn', 'orders_clean')"))
