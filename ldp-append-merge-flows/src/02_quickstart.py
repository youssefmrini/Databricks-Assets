# Databricks notebook source
# MAGIC %md
# MAGIC # Quickstart: add a region without replaying deliveries
# MAGIC Load the runner after creating your setup with `./demo.sh up` to compare a streaming UNION with separate append-flow checkpoints.

# COMMAND ----------

# MAGIC %run ./pipeline_runner

# COMMAND ----------

# MAGIC %md
# MAGIC Reset your synthetic inputs and partner ledgers before the initial full refresh so you can rerun this notebook alone.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %md
# MAGIC ## Two pipelines, same 200 orders
# MAGIC Start both pipelines with US and EU. A [full refresh](https://docs.databricks.com/aws/en/ldp/full-refresh-st) replaces their tables and resets checkpoints. Compare their counts while both feeds start empty.

# COMMAND ----------

run_updates(
    orders_flows=dict(regions="us,eu", full_refresh=True),
    orders_union=dict(regions="us,eu", full_refresh=True),
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'flows' AS pipeline, 'table' AS target, count(*) AS rows FROM orders
# MAGIC UNION ALL SELECT 'flows', 'feed', count(*) FROM partner_feed
# MAGIC UNION ALL SELECT 'union', 'table', count(*) FROM orders_union
# MAGIC UNION ALL SELECT 'union', 'feed', count(*) FROM partner_feed_union;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add APAC: the UNION breaks, the flow just runs
# MAGIC Add APAC with an [append flow](https://docs.databricks.com/aws/en/ldp/flow-examples#replace-union) without a full refresh. Check for the UNION's checkpoint-source mismatch, not an arbitrary failure. Expect 300 rows in the flow table and feed, while both UNION outputs stay at 200.

# COMMAND ----------

run_updates(
    orders_flows=dict(regions="us,eu,apac"),
    orders_union=dict(regions="us,eu,apac", expect_error="sources in the checkpoint offsets"),
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'flows' AS pipeline, 'table' AS target, count(*) AS rows FROM orders
# MAGIC UNION ALL SELECT 'flows', 'feed', count(*) FROM partner_feed
# MAGIC UNION ALL SELECT 'union', 'table', count(*) FROM orders_union
# MAGIC UNION ALL SELECT 'union', 'feed', count(*) FROM partner_feed_union;

# COMMAND ----------

# MAGIC %md
# MAGIC ## The full refresh that fixes the UNION resends every order
# MAGIC Repair the UNION with a full refresh. Because [sinks retain prior writes](https://docs.databricks.com/aws/en/ldp/concepts/sinks#limitations), expect 500 deliveries, 300 distinct orders, and 200 resends. Check that the flow feed stays at 300 deliveries with no resends. These results are not an exactly-once delivery guarantee.

# COMMAND ----------

run_updates(orders_union=dict(regions="us,eu,apac", full_refresh=True))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'flows' AS pipeline, count(*) AS rows_delivered,
# MAGIC        count(DISTINCT order_id) AS distinct_orders,
# MAGIC        count(*) - count(DISTINCT order_id) AS resent_orders
# MAGIC FROM partner_feed
# MAGIC UNION ALL
# MAGIC SELECT 'union', count(*), count(DISTINCT order_id), count(*) - count(DISTINCT order_id)
# MAGIC FROM partner_feed_union;
