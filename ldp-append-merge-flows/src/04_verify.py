# Databricks notebook source
# MAGIC %md
# MAGIC # Verify checkpoint continuity and partner redelivery
# MAGIC Load the runner after creating your setup to verify checkpoint continuity, history, and redelivery from a repeatable baseline.

# COMMAND ----------

# MAGIC %run ./pipeline_runner

# COMMAND ----------

# MAGIC %md
# MAGIC Reset your synthetic data and empty both delivery ledgers so you can run these checks independently of the teaching notebooks.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %md
# MAGIC ## Establish the same two-region baseline
# MAGIC Count rows and distinct identifiers together so you can distinguish replays from new orders. Use only this demo's known tables.

# COMMAND ----------

def counts(table):
    """Return row and distinct-order counts for an allowlisted demo table."""
    if table not in {"orders", "orders_union", "partner_feed", "partner_feed_union", "orders_history"}:
        raise ValueError(f"Unknown demo table: {table}")
    return tuple(spark.sql(f"SELECT count(*), count(DISTINCT order_id) FROM {table}").first())


run_updates(
    orders_flows=dict(regions="us,eu", full_refresh=True),
    orders_union=dict(regions="us,eu", full_refresh=True),
)
for table in ("orders", "orders_union", "partner_feed", "partner_feed_union"):
    assert counts(table) == (200, 200), f"Two-region baseline has 200 unique orders: {table}"
print("PASS: both tables and feeds start with 200 unique orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Adding APAC preserves only the independent checkpoints
# MAGIC Check the failure text and unchanged UNION outputs. Verify APAC identifiers, not just a larger row count, in both successful outputs.

# COMMAND ----------

outcome = run_updates(
    orders_flows=dict(regions="us,eu,apac"),
    orders_union=dict(regions="us,eu,apac", expect_error="sources in the checkpoint offsets"),
)
assert outcome["orders_union"]["state"] == "FAILED", "UNION fails after adding a source"
assert "sources in the checkpoint offsets" in outcome["orders_union"]["error"], "UNION fails on checkpoint source count"
assert counts("orders_union") == (200, 200), "Failed UNION preserves its 200 unique table rows"
assert counts("partner_feed_union") == (200, 200), "Failed UNION delivers no extra feed rows"
assert counts("orders") == (300, 300), "APAC append flow adds 100 without a full refresh"
assert counts("partner_feed") == (300, 300), "APAC feed has 300 unique orders with no resend"
for table in ("orders", "partner_feed"):
    missing = spark.sql(f"""
    SELECT count(*) FROM orders_apac AS expected
    LEFT ANTI JOIN {table} AS actual
      ON expected.order_id = actual.order_id AND actual.region = 'apac'
    """).first()[0]
    assert missing == 0, f"All APAC order identifiers arrived: {table}"
print("PASS: checkpoint mismatch is specific; APAC arrives only through flows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Repairing UNION resends 200 previously delivered orders
# MAGIC Check that the refreshed UNION table has no duplicates while its feed retains 200 earlier writes. Backfill 2025 into the flow table in parallel. Expect both flow outputs to reach 600 unique orders.

# COMMAND ----------

history_2025 = run_updates(
    orders_union=dict(regions="us,eu,apac", full_refresh=True),
    orders_flows=dict(regions="us,eu,apac", backfill_batches="2025"),
)
assert counts("orders_union") == (300, 300), "UNION full refresh rebuilds 300 unique table rows"
assert counts("partner_feed_union") == (500, 300), "UNION full refresh resends exactly 200 orders"
assert counts("orders") == (600, 600), "2025 backfill adds exactly 300 unique orders"
assert counts("partner_feed") == (600, 600), "2025 backfill delivers exactly 300 new orders"
print("PASS: UNION feed has 500 deliveries, 300 distinct orders, 200 resends")

# COMMAND ----------

# MAGIC %md
# MAGIC ## History appends once, including across unchanged reruns
# MAGIC Repeat the same configuration, then add 2024 while keeping 2025 defined. Insert five late 2025 keys before that second update. Check that the completed flow ignores them while the new slice adds 200 rows.

# COMMAND ----------

run_updates(orders_flows=dict(regions="us,eu,apac", backfill_batches="2025"))
assert counts("orders") == (600, 600), "Unchanged ONCE settings append zero table rows"
assert counts("partner_feed") == (600, 600), "Unchanged ONCE settings append zero feed rows"
spark.sql("""
INSERT INTO orders_history
SELECT 5901 + id, CASE WHEN id % 2 = 0 THEN 'us' ELSE 'eu' END,
       CAST(99 AS DECIMAL(10,2)), TIMESTAMP '2025-12-31 00:00:00', '2025'
FROM range(5)
""")
history_2024 = run_updates(orders_flows=dict(regions="us,eu,apac", backfill_batches="2025,2024"))
assert counts("orders") == (800, 800), "Adding 2024 contributes only its 200 unique orders"
assert counts("partner_feed") == (800, 800), "Retaining 2025 does not resend its history"

# COMMAND ----------

# MAGIC %md
# MAGIC Filter the event log to your two backfill update IDs to exclude previous notebook runs. Count output only from flow-progress events with a non-null row metric.

# COMMAND ----------

backfill_events = spark.sql("""
WITH written AS (
  SELECT origin.update_id,
         sum(details:flow_progress.metrics.num_output_rows::bigint) AS rows_written
  FROM event_log(TABLE(orders))
  WHERE event_type = 'flow_progress'
    AND substring_index(origin.flow_name, '.', -1) = 'backfill_2025'
    AND origin.update_id IN (:history_2025, :history_2024)
    AND details:flow_progress.metrics.num_output_rows IS NOT NULL
  GROUP BY origin.update_id
  HAVING sum(details:flow_progress.metrics.num_output_rows::bigint) > 0
)
SELECT count(*), coalesce(sum(rows_written), 0),
       count_if(update_id = :history_2025 AND rows_written = 300) FROM written
""", args={
    "history_2025": history_2025["orders_flows"]["update_id"],
    "history_2024": history_2024["orders_flows"]["update_id"],
}).first()
assert tuple(backfill_events) == (1, 300, 1), "Event log attributes 2025's 300 rows to only its first update"
print("PASS: history reaches 600, stays 600, then reaches 800 unique deliveries")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Late history requires a new slice
# MAGIC Check that the completed ONCE flow ignored your five inserted keys. Reconcile against history, then move those keys to a new batch and flow name. Reuse the preceding update rather than run another unchanged update.

# COMMAND ----------

assert counts("orders") == (800, 800), "Finished ONCE flow ignores late history rows"
assert counts("partner_feed") == (800, 800), "Ignored late history creates no deliveries"
missing = spark.sql("""
SELECT count(*) FROM orders_history AS history
LEFT ANTI JOIN orders AS actual ON history.order_id = actual.order_id
""").first()[0]
assert missing == 5, "Reconciliation detects exactly five late history keys"

# COMMAND ----------

spark.sql("UPDATE orders_history SET batch = '2025_late' WHERE order_id BETWEEN 5901 AND 5905")
run_updates(orders_flows=dict(regions="us,eu,apac", backfill_batches="2025,2024,2025_late"))
assert counts("orders") == (805, 805), "New slice name admits five late orders exactly once"
assert counts("partner_feed") == (805, 805), "New slice delivers five previously missing keys"
missing = spark.sql("""
SELECT count(*) FROM orders_history AS history
LEFT ANTI JOIN orders AS actual ON history.order_id = actual.order_id
""").first()[0]
assert missing == 0, "New slice leaves no historical keys missing"
print("PASS: late keys are ignored until a distinct backfill slice is configured")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Renamed flow checkpoints replay all 300 live orders
# MAGIC Leave your backfill flow names unchanged. Verify 100 duplicate deliveries per region, not only an increased total.

# COMMAND ----------

run_updates(orders_flows=dict(
    regions="us,eu,apac", backfill_batches="2025,2024,2025_late", flow_prefix="ingest",
))
assert counts("orders") == (1105, 805), "Renaming live flows duplicates exactly 300 table rows"
assert counts("partner_feed") == (1105, 805), "Renaming live flows resends exactly 300 deliveries"
for table in ("orders", "partner_feed"):
    duplicates = spark.sql(f"""
    SELECT region, count(*) - count(DISTINCT order_id) AS repeats
    FROM {table} GROUP BY region
    """)
    assert duplicates.count() == 3, f"Renamed flows retain all three regions: {table}"
    assert duplicates.where("repeats <> 100").count() == 0, f"Renamed flows repeat 100 per region: {table}"
print("PASS: changed live flow names replay 100 orders per region in both outputs")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Full refresh rebuilds orders, not the delivery ledger
# MAGIC Check that all ONCE slices rerun. Expect your external feed to keep old rows and append the rebuilt 805, reaching 1910 deliveries for 805 distinct orders.

# COMMAND ----------

before = counts("partner_feed")[0]
run_updates(orders_flows=dict(
    regions="us,eu,apac", backfill_batches="2025,2024,2025_late", flow_prefix="from", full_refresh=True,
))
assert counts("orders") == (805, 805), "Full refresh rebuilds clean orders including ONCE history"
assert counts("partner_feed") == (before + 805, 805), "Full refresh preserves sink rows and resends 805"
assert counts("partner_feed") == (1910, 805), "Partner ledger retains both rename and full-refresh replays"
print("PASS: orders 805/805; feed 1910/805 after full refresh")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Blocking table reset still replays the sink
# MAGIC Set [pipelines.reset.allowed](https://docs.databricks.com/aws/en/ldp/properties#table-properties) to false. Check that your table stays at 805 rows while the sink adds 805, reaching 2715 deliveries. Deduplicate your read to return one row per order. These checks use nine update rounds with independent pipeline work in parallel.

# COMMAND ----------

before = counts("partner_feed")[0]
blocked = run_updates(orders_flows=dict(
    regions="us,eu,apac", backfill_batches="2025,2024,2025_late", allow_reset="false", full_refresh=True,
))
assert counts("orders") == (805, 805), "Blocking full refresh preserves 805 unique table rows"
assert counts("partner_feed") == (before + 805, 805), "Blocking table reset still resends all 805 sink rows"
assert counts("partner_feed") == (2715, 805), "Blocked table reset leaves 2715 deliveries for 805 orders"
print("PASS: blocked reset leaves orders 805/805; feed 2715/805")

# COMMAND ----------

# MAGIC %md
# MAGIC Check your blocked update's event log for no rewritten table rows and 805 sink output rows. Distinguish a preserved table from one rebuilt with identical keys. Deduplicate your read to remove repeated keys, not past deliveries.

# COMMAND ----------

blocked_output = spark.sql("""
SELECT coalesce(sum(CASE WHEN substring_index(origin.flow_name, '.', -1) <> 'to_partner_feed'
                         THEN details:flow_progress.metrics.num_output_rows::bigint END), 0),
       coalesce(sum(CASE WHEN substring_index(origin.flow_name, '.', -1) = 'to_partner_feed'
                         THEN details:flow_progress.metrics.num_output_rows::bigint END), 0)
FROM event_log(TABLE(orders))
WHERE event_type = 'flow_progress' AND origin.update_id = :update_id
  AND details:flow_progress.metrics.num_output_rows IS NOT NULL
""", args={"update_id": blocked["orders_flows"]["update_id"]}).first()
assert tuple(blocked_output) == (0, 805), "Blocked refresh writes no table rows but replays 805 sink rows"
deduplicated = spark.sql("""
SELECT order_id, region, amount, ordered_at FROM partner_feed
QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY ordered_at) = 1
""")
assert deduplicated.count() == 805, "Consumer key deduplication returns 805 rows"
assert deduplicated.select("order_id").distinct().count() == 805, "Consumer read has one row per order"
print("PASS: blocked reset leaves orders 805/805; feed 2715/805; consumer read 805/805")
