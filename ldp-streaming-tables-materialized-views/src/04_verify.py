# Databricks notebook source
# MAGIC %md
# MAGIC # Verify file processing and refresh semantics
# MAGIC Reset inputs and fully refresh before checking results and row counts. No earlier teaching notebook is required. Setup runs automatically; the deployed pipeline and matching catalog, schema, and pipeline_id widgets are required. Show the optimizer's technique, but never assert which technique it chooses.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./pipeline_helper

# COMMAND ----------

# MAGIC %md
# MAGIC ## Measure streaming tables independently of event metrics
# MAGIC Compare row counts and distinct order IDs before and after zero-output updates, even when streaming metrics are absent.

# COMMAND ----------

from pyspark.errors import AnalysisException

def streaming_counts():
    """Snapshot row and distinct order counts for both streaming tables."""
    return {
        table_name: spark.table(table_name).selectExpr(
            "COUNT(*) AS rows", "COUNT(DISTINCT order_id) AS distinct_orders"
        ).first()
        for table_name in ("orders_bronze", "orders_priced")
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the 100-row baseline
# MAGIC Each batch includes an unknown product and a NULL quantity. Bronze contains 100 rows; priced and MV order counts are 99. Revenue is 7,250: goods has 50 orders / 1,250, supplies has 49 / 6,000.

# COMMAND ----------

initial_update = run_update(full_refresh=True)
baseline = pipeline_totals()
assert spark.table("products").count() == 4, "Four synthetic products are generated"
assert baseline.bronze_rows == 100 and baseline.priced_rows == baseline.mv_rows == 99, "Batch one produces 100 bronze and 99 priced and aggregated orders"
assert baseline.mv_revenue == baseline.priced_revenue == 7250, "Batch one contributes 7,250 revenue to both results"
assert spark.sql("SELECT order_id FROM orders_priced WHERE product_id = 99").count() == 0, "The inner join drops the unknown product"
assert spark.sql("SELECT order_id FROM orders_priced WHERE order_id = 199 AND quantity IS NULL AND amount IS NULL").count() == 1, "The NULL quantity row retains a NULL amount"
assert spark.sql("SELECT category FROM revenue_by_category WHERE category = 'goods' AND order_count = 50 AND revenue = 1250").count() == 1, "Batch-one goods has 50 orders and 1,250 revenue"
assert spark.sql("SELECT category FROM revenue_by_category WHERE category = 'supplies' AND order_count = 49 AND revenue = 6000").count() == 1, "Batch-one supplies has 49 orders and 6,000 revenue"
events = refresh_evidence(initial_update, min_rows=99)
assert streaming_rows_written(events) == {"orders_bronze": 100, "orders_priced": 99}, "Full refresh writes 100 bronze and 99 priced rows"
display(spark.table("revenue_by_category").orderBy("category"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reject invalid or repeated batch writes before changing files
# MAGIC Reject NULL, booleans, zero, negatives, unsupported batch numbers, and non-integers. An existing batch folder must refuse replacement. Confirm the landed files are unchanged after every rejected attempt.

# COMMAND ----------

original_files = sorted((entry.name, entry.size) for entry in dbutils.fs.ls(f"{landing_path}/batch_1"))
for invalid_batch in (None, True, 0, -1, 3, 1.0, "2"):
    refused = False
    try:
        land_batch(invalid_batch)
    except ValueError:
        refused = True
    assert refused, f"Invalid batch {invalid_batch!r} is rejected before writing"
path_refused = False
try:
    land_batch(1)
except AnalysisException as error:
    if not (error.getCondition() or "").startswith("PATH_ALREADY_EXISTS"):
        raise
    path_refused = True
    print(f"Error condition: {error.getCondition()}")
assert path_refused, "Existing batch paths refuse replacement"
remaining_files = sorted((entry.name, entry.size) for entry in dbutils.fs.ls(f"{landing_path}/batch_1"))
assert remaining_files == original_files, "Rejected batch writes leave landed files unchanged"
print("PASS: invalid and repeated batch writes leave files unchanged")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check duplicate loads and zero streaming output with no new files
# MAGIC The same INSERT doubles naive rows and revenue. With no new files, the pipeline changes neither totals nor contents and reports zero streaming output rows. Completed updates without streaming output metrics count as zero. Check provenance against folder-derived batch labels, not Spark's part-file names.

# COMMAND ----------

reset_naive()
once = append_naive()
twice = append_naive()
assert once.rows == 99 and once.revenue == 7250, "Naive first load has 99 rows and 7,250 revenue"
assert twice.rows == once.rows * 2 == 198, "Loading identical files twice produces 198 naive rows"
assert twice.revenue == once.revenue * 2 == 14500, "Loading identical files twice produces 14,500 naive revenue"
before_no_files = streaming_counts()
no_files_update = run_update()
assert streaming_counts() == before_no_files, "No-new-files update preserves row and distinct order_id counts in both streaming tables"
assert pipeline_totals() == baseline, "No-new-files update leaves all counts and revenues unchanged"
events = refresh_evidence(no_files_update)
assert streaming_rows_written(events) == {"orders_bronze": 0, "orders_priced": 0}, "No-new-files update writes zero rows to both streaming tables"
expected = spark.sql("""
    SELECT order_id, product_id, quantity,
           regexp_extract(_metadata.file_path, 'batch_[0-9]+', 0) AS source_batch
    FROM read_files(:path, format => 'json', schema => :order_schema)
""", {"path": landing_path, "order_schema": order_schema})
bronze = spark.table("orders_bronze").select("order_id", "product_id", "quantity", "source_batch")
assert bronze.exceptAll(expected).count() == 0 and expected.exceptAll(bronze).count() == 0, "Bronze matches file contents and folder-derived batch labels"
assert bronze.where("source_batch = 'batch_1'").count() == 100, "The batch-one label identifies all 100 original orders"
display(spark.sql("SELECT COUNT(*) AS rows, SUM(amount) AS revenue FROM orders_naive"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check only new orders are appended
# MAGIC Batch two adds 100 bronze rows, 99 priced orders, and 7,250 revenue. Totals become 200 / 198 / 198 orders and 14,500 revenue. Refresh planning is displayed, not asserted.

# COMMAND ----------

land_batch(2)
append_update = run_update()
appended = pipeline_totals()
assert appended.bronze_rows == 200 and appended.priced_rows == appended.mv_rows == 198, "Two batches produce 200 bronze and 198 priced and aggregated orders"
assert appended.mv_revenue - baseline.mv_revenue == 7250, "Batch two adds only its own 7,250 revenue"
assert appended.priced_revenue == appended.mv_revenue == 14500, "Streaming and materialized revenue agree before dimension changes"
assert spark.sql("SELECT order_id FROM orders_priced WHERE product_id = 99").count() == 0, "Both batches drop the unknown product"
assert spark.sql("SELECT order_id FROM orders_priced WHERE order_id IN (199, 299) AND quantity IS NULL AND amount IS NULL").count() == 2, "Both batches retain the NULL quantity and amount rows"
assert spark.sql("SELECT COUNT(DISTINCT order_id) AS distinct_orders FROM orders_bronze").first().distinct_orders == 200, "Generated batches introduce no repeated order keys"
assert spark.sql("SELECT order_id FROM orders_bronze WHERE order_id BETWEEN 100 AND 199 AND source_batch = 'batch_1'").count() == 100, "New files preserve the original batch exactly once"
assert spark.sql("SELECT order_id FROM orders_bronze WHERE source_batch = 'batch_2'").count() == 100, "Batch two has its own 100 rows"
events = refresh_evidence(append_update, min_rows=99)
assert streaming_rows_written(events) == {"orders_bronze": 100, "orders_priced": 99}, "Append update writes only 100 new bronze and 99 priced rows"
run_update()
assert pipeline_totals() == appended, "Rerunning after batch two still processes each file once"
display(spark.sql("SELECT source_batch, COUNT(*) AS rows FROM orders_bronze GROUP BY source_batch"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check changed categories and rejected DELETE
# MAGIC Product one moves to clearance. All 50 processed product-one orders stay in goods in the streaming table, but move to clearance in the MV. Compare every MV category with a fresh join. The helper accepts only the view-type write restriction, not unrelated failures.

# COMMAND ----------

spark.sql("UPDATE products SET category = 'clearance' WHERE product_id = 1")
before_category = streaming_counts()
category_update = run_update()
assert streaming_counts() == before_category, "Dimension-only update preserves row and distinct order_id counts in both streaming tables"
events = refresh_evidence(category_update)
assert streaming_rows_written(events) == {"orders_bronze": 0, "orders_priced": 0}, "Dimension changes alone write no streaming rows"
assert spark.sql("SELECT order_id FROM orders_priced WHERE product_id = 1 AND category = 'goods'").count() == 50, "Streaming joins retain the old category on all processed product-one rows"
assert spark.sql("SELECT order_id FROM orders_priced WHERE category = 'clearance'").count() == 0, "Dimension updates do not rewrite streaming categories"
assert spark.sql("SELECT category FROM revenue_by_category WHERE category = 'clearance' AND order_count = 50 AND revenue = 500").count() == 1, "MV moves all 50 product-one orders and 500 revenue to clearance"
expected_rollup = spark.sql("""
    SELECT products.category, COUNT(*) AS order_count, SUM(orders.quantity * products.price) AS revenue
    FROM orders_bronze orders INNER JOIN products ON orders.product_id = products.product_id
    GROUP BY products.category
""")
actual_rollup = spark.table("revenue_by_category").select("category", "order_count", "revenue")
assert actual_rollup.exceptAll(expected_rollup).count() == 0 and expected_rollup.exceptAll(actual_rollup).count() == 0, "MV equals a fresh join and aggregate for every category"
before_rejection = pipeline_totals()
rejected_mv_write()
assert pipeline_totals() == before_rejection, "Rejected direct DELETE leaves counts and revenue unchanged"
remaining_rollup = spark.table("revenue_by_category").select("category", "order_count", "revenue")
assert remaining_rollup.exceptAll(expected_rollup).count() == 0 and expected_rollup.exceptAll(remaining_rollup).count() == 0, "Rejected DELETE leaves every category result unchanged"
display(category_comparison())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check source retention and full refresh
# MAGIC After batch one's files are removed, a normal update retains 200 bronze and 198 priced orders. Full refresh rebuilds bronze / priced / MV order counts to 100 / 99 / 99 and revenue to 7,250. Streaming results also use the current dimension.

# COMMAND ----------

dbutils.fs.rm(f"{landing_path}/batch_1", True)
assert not any(entry.name.rstrip('/') == 'batch_1' for entry in dbutils.fs.ls(landing_path)), "Batch-one files are removed from the source"
run_update()
assert pipeline_totals() == before_rejection, "Normal update retains 200 bronze and 198 priced and aggregated orders after source deletion"
run_update(full_refresh=True)
rebuilt = pipeline_totals()
assert rebuilt.bronze_rows == 100 and rebuilt.priced_rows == rebuilt.mv_rows == 99, "Full refresh rebuilds 100 bronze and 99 priced and aggregated orders"
assert rebuilt.mv_revenue == rebuilt.priced_revenue == 7250, "Full refresh retains only batch two's 7,250 revenue"
assert spark.sql("SELECT order_id FROM orders_bronze WHERE order_id < 200 OR source_batch <> 'batch_2'").count() == 0, "Full refresh cannot recover removed batch-one history"
assert spark.sql("SELECT order_id FROM orders_priced WHERE product_id = 1 AND category = 'clearance'").count() == 25, "Full refresh reapplies current dimension values to streaming rows"
assert category_comparison().where("NOT (streaming_orders <=> mv_orders) OR NOT (streaming_revenue <=> mv_revenue)").count() == 0, "Full refresh makes streaming and materialized categories agree"
display(category_comparison())
print("PASS: file processing, zero-output update, dimension changes, rejected DELETE, and retention")
