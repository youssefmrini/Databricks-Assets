# Databricks notebook source
# MAGIC %md
# MAGIC # Quickstart: stop counting the same files twice
# MAGIC Compare an unconditional file load with a pipeline checkpoint. The order with the unknown product silently disappears from both priced results; a LEFT JOIN or an expectation would surface it. The NULL quantity produces a NULL amount, which SUM ignores.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./pipeline_helper

# COMMAND ----------

# MAGIC %md
# MAGIC ## Loading the same files twice doubles the revenue
# MAGIC A batch [read_files](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files) read has no memory of the previous INSERT. The first load writes 99 rows and 7,250 revenue; the second reaches 198 rows and 14,500. Checkpoints track files, not duplicate order keys.

# COMMAND ----------

initial_update = run_update(full_refresh=True)
refresh_evidence(initial_update, min_rows=99)
reset_naive()
once = append_naive()
twice = append_naive()
display(spark.sql("""
    SELECT 'one load' AS attempt, :once_rows AS rows, :once_revenue AS revenue
    UNION ALL SELECT 'two loads', :twice_rows, :twice_revenue
""", {"once_rows": once.rows, "once_revenue": once.revenue,
      "twice_rows": twice.rows, "twice_revenue": twice.revenue}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## The pipeline reads each file once
# MAGIC A normal update with no new files writes zero streaming rows and leaves totals unchanged. The event log shows the MV refresh technique. Definitions: [SQL ingestion](pipeline/orders_bronze.sql), [Python streaming join](pipeline/orders_priced.py), [SQL materialized view](pipeline/revenue_by_category.sql).

# COMMAND ----------

before = pipeline_totals()
no_files_update = run_update()
refresh_evidence(no_files_update)
after = pipeline_totals()
display(spark.sql("""
    SELECT 'before normal update' AS stage, :before_rows AS rows, :before_revenue AS revenue
    UNION ALL SELECT 'after normal update', :after_rows, :after_revenue
""", {"before_rows": before.bronze_rows, "before_revenue": before.mv_revenue,
      "after_rows": after.bronze_rows, "after_revenue": after.mv_revenue}))
display(spark.table("revenue_by_category").orderBy("category"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## New files add only their own rows
# MAGIC Batch two adds 100 bronze rows and 99 priced rows. Bronze / priced / MV order counts reach 200 / 198 / 198; revenue reaches 14,500. Folder-derived batch labels show which files contribute each order.

# COMMAND ----------

land_batch(2)
append_update = run_update()
refresh_evidence(append_update, min_rows=99)
display(spark.sql("""
    SELECT source_batch, COUNT(*) AS rows, MIN(order_id) AS first_order, MAX(order_id) AS last_order
    FROM orders_bronze GROUP BY source_batch ORDER BY first_order
"""))
display(spark.table("revenue_by_category").orderBy("category"))
