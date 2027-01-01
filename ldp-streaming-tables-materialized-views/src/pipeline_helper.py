# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline experiment helpers
# MAGIC Load helpers from a teaching notebook after data generation, or run this utility alone to define them. Setup is idempotent and does not reset inputs. Updates run sequentially. Read refresh evidence without assuming a particular materialized-view strategy.

# COMMAND ----------

# MAGIC %run ./00_setup

# COMMAND ----------

import time
from uuid import UUID
from databricks.sdk import WorkspaceClient
from pyspark.errors import AnalysisException
from pyspark.sql import functions as fn

dbutils.widgets.text("pipeline_id", "")
landing_path = f"/Volumes/{catalog}/{schema}/landing"
order_schema = "order_id BIGINT, product_id BIGINT, quantity BIGINT"

def update_events(update_id):
    """Return this update's event log without exposing workspace identifiers."""
    return spark.sql("""
        SELECT timestamp, element_at(split(origin.flow_name, '[.]'), -1) AS flow_name,
               event_type, level, message, details
        FROM event_log(:pipeline_id) WHERE origin.update_id = :update_id
    """, {"pipeline_id": dbutils.widgets.get("pipeline_id"), "update_id": update_id})

def checked_client(pipeline_id):
    """Refuse to update a pipeline outside this demo's configured catalog and schema."""
    UUID(pipeline_id)
    client = WorkspaceClient()
    specification = client.pipelines.get(pipeline_id=pipeline_id).spec
    if not (specification.catalog == catalog and specification.schema == schema
            and specification.name == f"Shop revenue ({schema})"):
        raise ValueError("pipeline_id must identify this schema's deployed Shop revenue pipeline")
    return client

# COMMAND ----------

# MAGIC %md
# MAGIC ## Wait for the update's terminal state
# MAGIC [Pipeline updates](https://docs.databricks.com/aws/en/ldp/updates) finish before subsequent reads. Failure diagnostics come from that update's event log. A full refresh resets the whole graph, including both streaming tables.

# COMMAND ----------

def run_update(full_refresh=False):
    """Start a pipeline update, poll every three seconds, and return its completed update ID."""
    pipeline_id = dbutils.widgets.get("pipeline_id")
    client = checked_client(pipeline_id)
    started = time.monotonic()
    update_id = client.pipelines.start_update(
        pipeline_id=pipeline_id, full_refresh=full_refresh
    ).update_id
    while True:
        state = client.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id).update.state
        state = getattr(state, "value", state)
        if state in {"COMPLETED", "FAILED", "CANCELED"}:
            break
        if time.monotonic() - started >= 20 * 60:
            raise TimeoutError(f"Pipeline update {update_id} did not finish within 20 minutes")
        time.sleep(3)
    if state != "COMPLETED":
        errors = update_events(update_id).where("level = 'ERROR'").agg(
            fn.concat_ws(" | ", fn.collect_list("message")).alias("message")
        ).first().message
        raise RuntimeError(f"Pipeline {state}: {errors or 'No ERROR message delivered to event log'}")
    print(f"Pipeline {state}; full_refresh={full_refresh}; elapsed={time.monotonic() - started:.1f} s")
    return update_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Measure counts and money, not checkpoint internals
# MAGIC Aggregate each output once. Keep decimal arithmetic for revenue. Compare the streaming join's stored categories with the materialized view's current categories.

# COMMAND ----------

def pipeline_totals():
    """Read the three dataset totals into one small result row."""
    return spark.sql("""
        SELECT bronze.bronze_rows, priced.priced_rows, priced.priced_revenue, rollup.mv_rows, rollup.mv_revenue
        FROM (SELECT COUNT(*) AS bronze_rows FROM orders_bronze) bronze
        CROSS JOIN (SELECT COUNT(*) AS priced_rows, SUM(amount) AS priced_revenue FROM orders_priced) priced
        CROSS JOIN (SELECT SUM(order_count) AS mv_rows, SUM(revenue) AS mv_revenue FROM revenue_by_category) rollup
    """).first()

def category_comparison():
    """Show ingestion-time and refresh-time categories side by side."""
    return spark.sql("""
        SELECT COALESCE(streaming.category, materialized.category) AS category,
               streaming.order_count AS streaming_orders, streaming.revenue AS streaming_revenue,
               materialized.order_count AS mv_orders, materialized.revenue AS mv_revenue
        FROM (SELECT category, COUNT(*) AS order_count, SUM(amount) AS revenue
              FROM orders_priced GROUP BY category) streaming
        FULL OUTER JOIN revenue_by_category materialized ON streaming.category = materialized.category
        ORDER BY category
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inspect rows written and refresh planning
# MAGIC The [event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs) records flow metrics and planning information. Report the observed messages; do not infer incremental execution just because an update was small. Event delivery is best effort.

# COMMAND ----------

def streaming_rows_written(events):
    """Sum reported streaming output rows; completed updates with no output metrics wrote zero."""
    metrics = events.where("event_type = 'flow_progress' AND flow_name IN ('orders_bronze', 'orders_priced')")
    totals = metrics.selectExpr(
        "flow_name", "TRY_CAST(details:flow_progress.metrics.num_output_rows AS BIGINT) AS rows_written"
    ).groupBy("flow_name").agg(fn.sum(fn.coalesce("rows_written", fn.lit(0))).alias("rows_written"))
    result = {"orders_bronze": 0, "orders_priced": 0}
    result.update({row.flow_name: row.rows_written for row in totals.toLocalIterator()})
    return result

# COMMAND ----------

def completed_refresh_events(update_id, min_rows=0):
    """Wait for completed-update telemetry and MV planning, including updates without streaming output."""
    deadline = time.monotonic() + 60
    while True:
        events = update_events(update_id)
        completed = events.where("details:update_progress.state = 'COMPLETED'").limit(1).count()
        metrics_ready = all(rows >= min_rows for rows in streaming_rows_written(events).values())
        planning = events.where("""
            details:planning_information IS NOT NULL AND flow_name = 'revenue_by_category'
            AND message LIKE '%has been planned to be executed as %'
        """).limit(1).count()
        if completed and metrics_ready and planning:
            return events
        if time.monotonic() >= deadline:
            raise RuntimeError("Refresh telemetry missing after 60 seconds; event delivery is best effort. Inspect the event log before retrying verification.")
        time.sleep(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Show the optimizer's choice, including no-op updates
# MAGIC A completed update may have no streaming output metrics: report zero for those flows, not a missing-telemetry error. Planning rows are identified by their details payload, not event_type. Shorten three-level flow names for display. The technique belongs to this update only.

# COMMAND ----------

def refresh_evidence(update_id, min_rows=0):
    """Show streaming output totals and the observed MV plan with short flow names."""
    events = completed_refresh_events(update_id, min_rows=min_rows)
    display(spark.createDataFrame(sorted(streaming_rows_written(events).items()), "flow_name STRING, rows_written LONG"))
    display(events.where("details:planning_information IS NOT NULL AND flow_name = 'revenue_by_category'").select(
        "flow_name",
        fn.regexp_extract("message", r"has been planned to be executed as ([A-Z_]+)[.]", 1).alias("technique"),
        fn.regexp_replace("message", r"Flow '[^']*[.]([^'.]+)'", r"Flow '$1'").alias("message"),
    ))
    return events

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reproduce the batch loader without checkpoints
# MAGIC Both inserts read the same files using [read_files](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files). The naive table has no bookkeeping to prevent the second append.

# COMMAND ----------

def reset_naive():
    """Empty the batch comparison table without changing pipeline datasets."""
    spark.sql("""
        CREATE TABLE IF NOT EXISTS orders_naive (
            order_id BIGINT, product_id BIGINT, quantity BIGINT, source_batch STRING,
            category STRING, amount DECIMAL(30,2)
        ) USING DELTA COMMENT 'Naive append-only comparison without file checkpoints'
    """)
    spark.sql("TRUNCATE TABLE orders_naive")

def append_naive():
    """Append all currently landed orders and return the naive revenue and count."""
    spark.sql("""
        INSERT INTO orders_naive
        SELECT orders.order_id, orders.product_id, orders.quantity,
               regexp_extract(orders._metadata.file_path, 'batch_[0-9]+', 0),
               products.category, orders.quantity * products.price
        FROM read_files(:path, format => 'json', schema => :order_schema) orders
        INNER JOIN products ON orders.product_id = products.product_id
    """, {"path": landing_path, "order_schema": order_schema})
    return spark.sql("SELECT COUNT(*) AS rows, SUM(amount) AS revenue FROM orders_naive").first()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Observe the write rejection without hiding other errors
# MAGIC Direct DELETE raises an EXPECT_TABLE_NOT_VIEW condition. Permission, parsing, and missing-object errors still stop execution rather than passing as write restrictions.

# COMMAND ----------

def rejected_mv_write():
    """Attempt a direct MV delete and accept only the view-type write restriction."""
    spark.sql("SELECT category, order_count, revenue FROM revenue_by_category LIMIT 1").first()
    try:
        spark.sql("DELETE FROM revenue_by_category")
    except AnalysisException as error:
        condition = error.getCondition() or ""
        if not condition.startswith("EXPECT_TABLE_NOT_VIEW"):
            raise
        print(f"DELETE rejected: {condition}")
        return condition
    raise AssertionError("Direct writes to the materialized view must fail")
