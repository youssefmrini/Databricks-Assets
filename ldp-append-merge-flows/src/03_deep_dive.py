# Databricks notebook source
# MAGIC %md
# MAGIC # Deep dive: backfill safely, then expose replay boundaries
# MAGIC Load the runner after creating your setup with `./demo.sh up` to explore history slices and replay boundaries independently of the quickstart.

# COMMAND ----------

# MAGIC %run ./pipeline_runner

# COMMAND ----------

# MAGIC %md
# MAGIC Reset your synthetic sources and both partner ledgers before rebuilding the table from all three regions and adding history.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load 2025 history without touching live flows
# MAGIC Start with 300 live orders, then add a batch-reading [ONCE append flow](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow). Use a full refresh only for the baseline. Check that the backfill adds 300 historical orders to both outputs, reaching 600 distinct orders without resends.

# COMMAND ----------

run_updates(orders_flows=dict(regions="us,eu,apac", full_refresh=True))
history_2025 = run_updates(orders_flows=dict(regions="us,eu,apac", backfill_batches="2025"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'table' AS target, count(*) AS rows, count(DISTINCT order_id) AS distinct_orders,
# MAGIC        count(*) - count(DISTINCT order_id) AS duplicates FROM orders
# MAGIC UNION ALL
# MAGIC SELECT 'feed', count(*), count(DISTINCT order_id), count(*) - count(DISTINCT order_id)
# MAGIC FROM partner_feed;

# COMMAND ----------

# MAGIC %md
# MAGIC ## The backfill code stays, the backfill does not rerun
# MAGIC Keep 2025 configured and add 2024 to reach 800 orders. Check the [event log](https://docs.databricks.com/aws/en/ldp/monitor-event-log-schema) for output per flow and update. Across these updates, `backfill_2025` writes 300 rows only in its first run. Keep completed ONCE flows defined for a later full refresh.

# COMMAND ----------

history_2024 = run_updates(orders_flows=dict(regions="us,eu,apac", backfill_batches="2025,2024"))

# COMMAND ----------

display(spark.sql("""
SELECT 'table' AS target, count(*) AS rows, count(DISTINCT order_id) AS distinct_orders FROM orders
UNION ALL SELECT 'feed', count(*), count(DISTINCT order_id) FROM partner_feed
"""))
display(spark.sql("""
SELECT substring_index(origin.flow_name, '.', -1) AS flow_name, origin.update_id,
       sum(details:flow_progress.metrics.num_output_rows::bigint) AS rows_written
FROM event_log(TABLE(orders))
WHERE event_type = 'flow_progress'
  AND origin.update_id IN (:history_2025, :history_2024)
  AND details:flow_progress.metrics.num_output_rows IS NOT NULL
GROUP BY origin.flow_name, origin.update_id
ORDER BY flow_name, origin.update_id
""", args={
    "history_2025": history_2025["orders_flows"]["update_id"],
    "history_2024": history_2024["orders_flows"]["update_id"],
}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A finished ONCE flow ignores late rows
# MAGIC Add five late 2025 orders and check for five missing keys. The completed flow does not rescan its batch. Move those keys into `2025_late` and configure that slice with a new flow name. Check that both outputs reach 805 distinct orders with no history missing.

# COMMAND ----------

spark.sql("""
INSERT INTO orders_history
SELECT 5901 + id, CASE WHEN id % 2 = 0 THEN 'us' ELSE 'eu' END,
       CAST(99 AS DECIMAL(10,2)), TIMESTAMP '2025-12-31 00:00:00', '2025'
FROM range(5)
""")
run_updates(orders_flows=dict(regions="us,eu,apac", backfill_batches="2025,2024"))
display(spark.sql("""
SELECT history.order_id, history.batch FROM orders_history AS history
LEFT ANTI JOIN orders AS delivered ON history.order_id = delivered.order_id
ORDER BY history.order_id
"""))

# COMMAND ----------

spark.sql("UPDATE orders_history SET batch = '2025_late' WHERE order_id BETWEEN 5901 AND 5905")
run_updates(orders_flows=dict(regions="us,eu,apac", backfill_batches="2025,2024,2025_late"))
display(spark.sql("""
SELECT count(*) AS missing_history FROM orders_history AS history
LEFT ANTI JOIN orders AS delivered ON history.order_id = delivered.order_id
"""))
display(spark.sql("""
SELECT 'table' AS target, count(*) AS rows, count(DISTINCT order_id) AS distinct_orders FROM orders
UNION ALL SELECT 'feed', count(*), count(DISTINCT order_id) FROM partner_feed
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Renaming a flow replays its source
# MAGIC Change `from_*` to `ingest_*` to see why [flow names identify checkpoints](https://docs.databricks.com/aws/en/ldp/flow-examples#separate-flow). Check that all 300 live orders replay into both outputs. Leave backfill names unchanged and expect 100 duplicates per region.

# COMMAND ----------

run_updates(orders_flows=dict(
    regions="us,eu,apac", backfill_batches="2025,2024,2025_late", flow_prefix="ingest",
))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'table' AS target, region, count(*) AS rows, count(DISTINCT order_id) AS distinct_orders,
# MAGIC        count(*) - count(DISTINCT order_id) AS duplicates FROM orders GROUP BY region
# MAGIC UNION ALL
# MAGIC SELECT 'feed', region, count(*), count(DISTINCT order_id), count(*) - count(DISTINCT order_id)
# MAGIC FROM partner_feed GROUP BY region ORDER BY target, region;

# COMMAND ----------

# MAGIC %md
# MAGIC ## A full refresh rebuilds the table and resends the feed
# MAGIC Restore `from_*` with a full refresh. Check that ONCE slices rerun and leave 805 clean table rows. The [sink keeps earlier writes](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-sink), adding 805 deliveries to reach 1910 for 805 distinct orders.

# COMMAND ----------

before = spark.sql("SELECT count(*) FROM partner_feed").first()[0]
run_updates(orders_flows=dict(
    regions="us,eu,apac", backfill_batches="2025,2024,2025_late", flow_prefix="from", full_refresh=True,
))
display(spark.sql("""
SELECT 'table' AS target, count(*) AS rows, count(DISTINCT order_id) AS distinct_orders FROM orders
UNION ALL SELECT 'feed', count(*), count(DISTINCT order_id) FROM partner_feed
"""))
after = spark.sql("SELECT count(*) FROM partner_feed").first()[0]
print(f"Full refresh added {after - before} deliveries; expected 805")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Blocking full refresh on the table does not protect the feed
# MAGIC Set [pipelines.reset.allowed](https://docs.databricks.com/aws/en/ldp/properties#table-properties) to false. Check that orders stays at 805 rows while the sink resends all 805, reaching 2715 deliveries. Deduplicate your read to return 805 orders, not undo side effects. Replayed rows are identical, so ties do not change the result.

# COMMAND ----------

before = spark.sql("SELECT count(*) FROM partner_feed").first()[0]
run_updates(orders_flows=dict(
    regions="us,eu,apac", backfill_batches="2025,2024,2025_late", allow_reset="false", full_refresh=True,
))
display(spark.sql("""
SELECT 'table' AS target, count(*) AS rows, count(DISTINCT order_id) AS distinct_orders FROM orders
UNION ALL SELECT 'feed', count(*), count(DISTINCT order_id) FROM partner_feed
"""))
after = spark.sql("SELECT count(*) FROM partner_feed").first()[0]
print(f"Blocked table reset still added {after - before} deliveries; expected 805")

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH deduplicated AS (
# MAGIC   SELECT order_id, region, amount, ordered_at, count(*) OVER () AS rows_delivered
# MAGIC   FROM partner_feed
# MAGIC   QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY ordered_at) = 1
# MAGIC )
# MAGIC SELECT max(rows_delivered) AS rows_delivered, count(*) AS orders_after_dedup
# MAGIC FROM deduplicated;
