# Databricks notebook source
# MAGIC %md
# MAGIC # Deep dive: choose the right refresh semantics
# MAGIC Reset files and products, then fully refresh before testing dimension changes and source retention. These experiments deliberately change and delete source data. Keep production inputs elsewhere.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./pipeline_helper

# COMMAND ----------

# MAGIC %md
# MAGIC ## See how each dataset was refreshed
# MAGIC In the [event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs), flow_name identifies the dataset and rows_written counts streaming output rows. The MV technique describes its refresh: COMPLETE_RECOMPUTE is a full recompute, NO_OP is no change, and GROUP_AGGREGATE is incremental. The message column includes planning details.

# COMMAND ----------

initial_update = run_update(full_refresh=True)
refresh_evidence(initial_update, min_rows=99)
no_files_update = run_update()
refresh_evidence(no_files_update)
land_batch(2)
append_update = run_update()
refresh_evidence(append_update, min_rows=99)

# COMMAND ----------

# MAGIC %md
# MAGIC ## A changed category separates streaming from materialized results
# MAGIC [Streaming joins do not recompute](https://docs.databricks.com/aws/en/ldp/concepts/streaming-tables) processed rows when a dimension changes. After product one moves to clearance, all 50 processed orders stay in goods in orders_priced but move to clearance in the MV. No new files means zero streaming output rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE products SET category = 'clearance' WHERE product_id = 1;
# MAGIC SELECT product_id, category, price FROM products ORDER BY product_id;

# COMMAND ----------

category_update = run_update()
refresh_evidence(category_update)
display(category_comparison())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing directly to the materialized view fails
# MAGIC DELETE FROM the MV raises AnalysisException with an EXPECT_TABLE_NOT_VIEW condition. The helper accepts only that condition prefix. Permission failures, missing objects, and other errors still stop execution.

# COMMAND ----------

rejected_mv_write()
display(spark.table("revenue_by_category").orderBy("category"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Full refresh only remembers what the source still has
# MAGIC Removing batch one's files leaves 200 bronze and 198 priced orders after a normal update. A [full refresh](https://docs.databricks.com/aws/en/ldp/full-refresh-st) rebuilds from batch two: 100 bronze / 99 priced / 99 MV orders, with 7,250 revenue. In production, set `pipelines.reset.allowed = false` on the `orders_bronze` table in `TBLPROPERTIES` to prevent accidental resets.

# COMMAND ----------

dbutils.fs.rm(f"{landing_path}/batch_1", True)
run_update()
retained = pipeline_totals()
run_update(full_refresh=True)
rebuilt = pipeline_totals()
display(spark.sql("""
    SELECT 'normal update after deletion' AS stage, :retained_rows AS rows, :retained_revenue AS revenue
    UNION ALL SELECT 'full refresh after deletion', :rebuilt_rows, :rebuilt_revenue
""", {"retained_rows": retained.bronze_rows, "retained_revenue": retained.mv_revenue,
      "rebuilt_rows": rebuilt.bronze_rows, "rebuilt_revenue": rebuilt.mv_revenue}))
display(category_comparison())
