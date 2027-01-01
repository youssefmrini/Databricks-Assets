# Databricks notebook source
# MAGIC %md
# MAGIC # Quickstart: keep current plans despite late CRM events
# MAGIC Compare a batch-local MERGE with [AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc). The next cell resets the data, so this notebook can be rerun alone after setup. The helper uses the job's `pipeline_id` widget.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./run_pipeline

# COMMAND ----------

# MAGIC %md
# MAGIC ## A plain MERGE brings back old plans
# MAGIC Reduce each batch to its latest event per customer: MERGE cannot match multiple source rows to one target row. This deliberately plain MERGE has no cross-batch sequence guard. After the late batch, 50 Enterprise customers become Pro and 10 deleted customers return.

# COMMAND ----------

def merge_batch(source):
    """Apply one validated, batch-deduplicated source without cross-batch ordering protection."""
    assert source in {"customer_events", "late_events"}, "use one of the two demo batches"
    spark.sql("""
        MERGE INTO customers_merge AS target
        USING (
          SELECT customer_id, plan, monthly_price, region, op, event_at
          FROM IDENTIFIER(:source)
          WHERE customer_id IS NOT NULL AND event_at IS NOT NULL
          QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY event_at DESC) = 1
        ) AS source ON target.customer_id = source.customer_id
        WHEN MATCHED AND source.op = 'DELETE' THEN DELETE
        WHEN MATCHED THEN UPDATE SET
          target.plan = source.plan, target.monthly_price = source.monthly_price,
          target.region = source.region, target.event_at = source.event_at
        WHEN NOT MATCHED AND source.op <> 'DELETE' THEN
          INSERT (customer_id, plan, monthly_price, region, event_at)
          VALUES (source.customer_id, source.plan, source.monthly_price, source.region, source.event_at)
    """, args={"source": source})

merge_batch("customer_events")
merge_batch("late_events")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT plan, count(*) AS customers,
# MAGIC        count_if(customer_id % 20 = 1) AS resurrected_customers
# MAGIC FROM customers_merge GROUP BY plan ORDER BY plan;

# COMMAND ----------

# MAGIC %md
# MAGIC ## AUTO CDC ignores arrival order
# MAGIC Resetting the source used an overwrite, so start with a full refresh. Then append the late batch and update incrementally. SCD1 keeps 50 Enterprise customers (25000.00 monthly) and 140 Starter customers (2800.00); the deleted customers stay deleted.

# COMMAND ----------

update_pipeline(full_refresh=True)
spark.sql("INSERT INTO customer_events SELECT * FROM late_events")
update_pipeline()

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH merged AS (
# MAGIC   SELECT plan, count(*) AS customers, sum(monthly_price) AS monthly_revenue
# MAGIC   FROM customers_merge GROUP BY plan
# MAGIC ), current_plans AS (
# MAGIC   SELECT plan, count(*) AS customers, sum(monthly_price) AS monthly_revenue
# MAGIC   FROM customers_current GROUP BY plan
# MAGIC )
# MAGIC SELECT coalesce(merged.plan, current_plans.plan) AS plan,
# MAGIC        coalesce(merged.customers, 0) AS merge_customers,
# MAGIC        coalesce(current_plans.customers, 0) AS auto_cdc_customers,
# MAGIC        coalesce(merged.monthly_revenue, 0) AS merge_monthly_revenue,
# MAGIC        coalesce(current_plans.monthly_revenue, 0) AS auto_cdc_monthly_revenue
# MAGIC FROM merged FULL OUTER JOIN current_plans ON merged.plan = current_plans.plan
# MAGIC ORDER BY plan;
