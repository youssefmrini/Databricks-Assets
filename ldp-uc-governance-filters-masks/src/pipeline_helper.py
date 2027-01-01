# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline helpers
# MAGIC Shared update polling, role simulation, and policy inspection. Set `pipeline_id` to the deployed bundle pipeline when running interactively. Job tasks receive it as a parameter. Defining these helpers does not start an update.

# COMMAND ----------

import time
import re
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("pipeline_id", "")

# COMMAND ----------

def run_update(full_refresh=False):
    """Start the widget's pipeline, wait for a terminal state, and return its update ID."""
    pipeline_id = validate_pipeline()
    client = WorkspaceClient()
    update_id = client.pipelines.start_update(
        pipeline_id=pipeline_id, full_refresh=full_refresh
    ).update_id
    deadline = time.monotonic() + 20 * 60
    while True:
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Pipeline update {update_id} did not finish within 20 minutes")
        update = client.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id).update
        state = update.state.value
        if state in {"COMPLETED", "FAILED", "CANCELED"}:
            break
        time.sleep(3)
    if state != "COMPLETED":
        events = client.pipelines.list_pipeline_events(
            pipeline_id=pipeline_id,
            filter=f"origin.update_id = '{update_id}' AND level = 'ERROR'",
            order_by=["timestamp desc"],
        )
        message = " | ".join(event.message for event in events if event.message)
        raise RuntimeError(f"Pipeline {state}: {message or 'No ERROR message in the event log'}")
    print(f"Pipeline {state}; full_refresh={full_refresh}")
    return update_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reject an unrelated pipeline before any reset
# MAGIC A full refresh clears streaming state. Validate the selected catalog, schema, and demo pipeline name before changing source data or starting an update. This also catches a missing interactive widget value.

# COMMAND ----------

def validate_pipeline():
    """Return the widget's pipeline ID only when its target and name match this demo."""
    catalog_name = dbutils.widgets.get("catalog")
    schema_name = dbutils.widgets.get("schema")
    if not all(re.fullmatch(r"\w+", name) for name in (catalog_name, schema_name)):
        raise ValueError("Use plain catalog and schema names")
    pipeline_id = dbutils.widgets.get("pipeline_id").strip()
    if not pipeline_id:
        raise ValueError("Set pipeline_id to the deployed bundle pipeline before resetting data")
    spec = WorkspaceClient().pipelines.get(pipeline_id=pipeline_id).spec
    expected = (catalog_name, schema_name, f"Governed orders ({schema_name})")
    if spec is None or (spec.catalog, spec.schema, spec.name) != expected:
        raise ValueError("pipeline_id must name this demo's pipeline in the selected catalog and schema")
    return pipeline_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Simulate roles without pretending to change identity
# MAGIC `act_as` only rewrites the entitlement of `session_user()`. It never impersonates another user. Validate inputs before the first write, and bind values rather than interpolating them into SQL.

# COMMAND ----------

def act_as(region, sees_pii):
    """Replace this session identity's entitlement with a region and an explicit PII flag."""
    if not isinstance(region, str) or not region.strip() or not isinstance(sees_pii, bool):
        raise ValueError("region must be nonempty text and sees_pii must be a boolean")
    spark.sql("""
      MERGE INTO entitlements AS target
      USING (SELECT session_user() AS principal, :region AS region, :pii AS sees_pii) AS source
      ON target.principal = source.principal
      WHEN MATCHED THEN UPDATE SET region = source.region, sees_pii = source.sees_pii
      WHEN NOT MATCHED THEN INSERT (principal, region, sees_pii)
        VALUES (source.principal, source.region, source.sees_pii)
    """, {"region": region, "pii": sees_pii})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inspect attached policies
# MAGIC Metadata queries stay within the selected schema.

# COMMAND ----------

def policy_metadata(kind):
    """Return row-filter or column-mask metadata for this demo schema."""
    if kind not in {"row_filters", "column_masks"}:
        raise ValueError("Choose row_filters or column_masks")
    columns = "table_name, filter_name, target_columns" if kind == "row_filters" else "table_name, column_name, mask_name"
    return spark.sql(f"""
      SELECT {columns} FROM information_schema.{kind}
      WHERE table_schema = current_schema()
    """)

