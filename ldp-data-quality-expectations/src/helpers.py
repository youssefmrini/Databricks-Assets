# Databricks notebook source
# MAGIC %md
# MAGIC # Helpers: pipeline control and event-log plumbing
# MAGIC Read validated widget names, use the demo namespace, and expose update-scoped metrics. This notebook contains no teaching transformations or data writes.

# COMMAND ----------

import re
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import ResourceConflict

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_data_quality_expectations")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value) for value in (catalog, schema)), "Use plain identifiers"
spark.sql("USE IDENTIFIER(:namespace)", {"namespace": f"{catalog}.{schema}"})
w = WorkspaceClient()
quality_name = f"Lakeflow Spark Declarative Pipelines Expectations: quality ({catalog}.{schema})"
gate_name = f"Lakeflow Spark Declarative Pipelines Expectations: gate ({catalog}.{schema})"

# COMMAND ----------

def start(name, full_refresh=True):
    """Start a refresh; retry conflicts for five minutes while a prior API retry drains."""
    escaped_name = name.replace("'", "''")
    matches = [pipeline for pipeline in w.pipelines.list_pipelines(
        filter=f"name LIKE '{escaped_name}'") if pipeline.name == name]
    assert len(matches) == 1, "Expected exactly one pipeline with the requested name"
    pipeline_id = matches[0].pipeline_id
    deadline = time.monotonic() + 300
    while True:
        try:
            update = w.pipelines.start_update(pipeline_id=pipeline_id, full_refresh=full_refresh)
            return pipeline_id, update.update_id
        except ResourceConflict:
            if time.monotonic() + 5 > deadline:
                raise
            time.sleep(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Wait for the requested update, not a later retry
# MAGIC Poll the returned update handle until it reaches a terminal state. A failed gate update remains an expected result, not a reason to follow an automatic retry.

# COMMAND ----------

def finish(run):
    """Wait at most twenty minutes; print and return the terminal update state."""
    deadline = time.monotonic() + 1200
    while time.monotonic() < deadline:
        update = w.pipelines.get_update(pipeline_id=run[0], update_id=run[1]).update
        state = update.state.value
        if state in {"COMPLETED", "FAILED", "CANCELED"}:
            print(f"Pipeline update: {state}")
            return state
        time.sleep(5)
    raise TimeoutError("Pipeline update did not finish within twenty minutes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Metrics belong to a specific update
# MAGIC Streaming-table quality counters occur on RUNNING micro-batch events, not necessarily COMPLETED events. Sum counters across batches and shorten three-part dataset names. [Event-log schema](https://docs.databricks.com/aws/en/ldp/monitor-event-logs#data-quality-metrics).

# COMMAND ----------

def metrics(update_id):
    """Return per-dataset, per-rule passed and failed counts for one quality update."""
    return spark.sql("""
      WITH batches AS (
        SELECT explode(from_json(details:flow_progress.data_quality.expectations::STRING,
          'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS rule
        FROM quality_events
        WHERE event_type = 'flow_progress' AND origin.update_id = :update_id
          AND details:flow_progress.status::STRING = 'RUNNING'
      )
      SELECT substring_index(replace(rule.dataset, '`', ''), '.', -1) AS dataset,
        rule.name AS expectation, sum(rule.passed_records) AS passed,
        sum(rule.failed_records) AS failed
      FROM batches GROUP BY 1, 2 ORDER BY 1, 2
    """, {"update_id": update_id})

# COMMAND ----------

def dropped(update_id):
    """Return row-level drop counters, without exploding expectations."""
    return spark.sql("""
      SELECT substring_index(replace(origin.flow_name, '`', ''), '.', -1) AS dataset,
        sum(details:flow_progress.data_quality.dropped_records::BIGINT) AS dropped_records
      FROM quality_events
      WHERE event_type = 'flow_progress' AND origin.update_id = :update_id
        AND details:flow_progress.status::STRING = 'RUNNING'
        AND details:flow_progress.data_quality IS NOT NULL
      GROUP BY 1 ORDER BY 1
    """, {"update_id": update_id})
