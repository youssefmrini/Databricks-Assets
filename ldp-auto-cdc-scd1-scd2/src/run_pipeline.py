# Databricks notebook source
# MAGIC %md
# MAGIC # Run the bundled AUTO CDC pipeline
# MAGIC Waits for each update before querying its tables. After `01_generate_data` overwrites the source, the first update must use `full_refresh=True`. Set the bundled pipeline's ID before running. A timeout raises but does not stop the update; check its state before rerunning a reset or cleanup.

# COMMAND ----------

import time
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("pipeline_id", "")
pipeline_id = dbutils.widgets.get("pipeline_id").strip()
assert pipeline_id, "Open the notebook from the job run, or paste the pipeline ID into the widget."

# COMMAND ----------

def update_pipeline(full_refresh=False):
    """Start an update, wait up to 15 minutes, and surface its first ERROR on failure."""
    client = WorkspaceClient()
    started = time.monotonic()
    deadline = started + 15 * 60
    update_id = client.pipelines.start_update(pipeline_id=pipeline_id, full_refresh=full_refresh).update_id
    state = "UNKNOWN"
    while time.monotonic() < deadline:
        update = client.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id).update
        state = update.state.value
        if state in {"COMPLETED", "FAILED", "CANCELED"}:
            break
        time.sleep(3)
    if time.monotonic() >= deadline:
        state = "TIMED_OUT"
    print(f"Pipeline {state} after {time.monotonic() - started:.0f} seconds")
    if state != "COMPLETED":
        events = client.pipelines.list_pipeline_events(
            pipeline_id=pipeline_id, filter="level = 'ERROR'", order_by=["timestamp asc"])
        message = next((event.message for event in events
                        if event.as_dict().get("level") == "ERROR"
                        and event.as_dict().get("origin", {}).get("update_id") == update_id),
                       "No ERROR event reported; update stopped or exceeded the 15-minute deadline.")
        raise RuntimeError(f"Pipeline {state}: {message}")
    return update_id
