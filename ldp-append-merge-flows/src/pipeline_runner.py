# Databricks notebook source
# MAGIC %md
# MAGIC # Run isolated pipeline updates
# MAGIC Load this runner before the teaching cells to run SDK updates in parallel with fresh defaults.

# COMMAND ----------

import time
from concurrent.futures import ThreadPoolExecutor
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_append_merge_flows")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

def _settings(update):
    """Apply fresh defaults and reject unknown setting names before any writes."""
    defaults = dict(regions="us,eu", backfill_batches="", flow_prefix="from", allow_reset="true", full_refresh=False)
    if set(update) - (set(defaults) | {"expect_error"}):
        raise ValueError("Use regions, backfill_batches, flow_prefix, allow_reset, full_refresh, or expect_error")
    return defaults | update

# COMMAND ----------

# MAGIC %md
# MAGIC ## Find an exact pipeline name
# MAGIC Deploy with `./demo.sh up` first so the runner can find your catalog and schema's pipelines.

# COMMAND ----------

def _start_update(client, name, settings):
    """Find the deployed pipeline, replace its settings, and start an update."""
    matches = [item for item in client.pipelines.list_pipelines(filter=f"name LIKE '{name}'") if item.name == name]
    if len(matches) != 1:
        raise RuntimeError(f"Expected one pipeline named {name}; run ./demo.sh up first")
    path = f"/api/2.0/pipelines/{matches[0].pipeline_id}"
    spec = client.api_client.do("GET", path)["spec"]
    configuration = spec.setdefault("configuration", {})
    configuration["demo.schema"] = f"{catalog}.{schema}"
    for field in ("regions", "backfill_batches", "flow_prefix", "allow_reset"):
        configuration[f"demo.{field}"] = settings[field]
    # Runtime edits to a bundle-managed pipeline are a demo device; in production change the source or bundle and deploy.
    client.api_client.do("PUT", path, body=spec)
    # Development mode turns off automatic retries, so the expected UNION failure shows up at once.
    body = {"full_refresh": settings["full_refresh"], "development": True}
    update = client.api_client.do("POST", f"{path}/updates", body=body)
    return path, update["update_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Poll one update for up to 15 minutes
# MAGIC Check the update ID and its real exception message rather than the pipeline's overall state.

# COMMAND ----------

def _update_error(client, path, update_id):
    """Extract the first exception message belonging to this update."""
    response = client.api_client.do("GET", f"{path}/events", query={"max_results": 100})
    for event in response.get("events", []):
        if event.get("origin", {}).get("update_id") != update_id:
            continue
        for exception in (event.get("error") or {}).get("exceptions", []):
            if exception.get("message"):
                return exception["message"]
    return "No exception message found for failed update"


def _poll_update(client, path, update_id):
    """Poll terminal state every three seconds with a 15-minute timeout."""
    deadline = time.monotonic() + 15 * 60
    while time.monotonic() < deadline:
        update = client.api_client.do("GET", f"{path}/updates/{update_id}")["update"]
        state = update["state"]
        if state in {"COMPLETED", "FAILED", "CANCELED"}:
            error = _update_error(client, path, update_id) if state == "FAILED" else ""
            return {"state": state, "error": error, "update_id": update_id}
        time.sleep(min(3, max(0, deadline - time.monotonic())))
    raise TimeoutError(f"Pipeline update exceeded 15 minutes: {update_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run updates in parallel and check expected failures
# MAGIC Read each pipeline's status line and first error line, with unexpected outcomes stopping your notebook.

# COMMAND ----------

def _execute_update(key, settings):
    """Run one SDK-only worker and report its outcome."""
    client = WorkspaceClient()
    name = f"{key} ({catalog}.{schema})"
    path, update_id = _start_update(client, name, settings)
    result = _poll_update(client, path, update_id)
    first_line = result["error"].splitlines()[0] if result["error"] else "-"
    print(f"{name} regions={settings['regions']} {result['state']} {first_line}")
    return result


def run_updates(**updates):
    """Run pipelines in parallel and require the configured failure substring."""
    settings = {key: _settings(update) for key, update in updates.items()}
    with ThreadPoolExecutor(max_workers=len(settings)) as pool:
        futures = {key: pool.submit(_execute_update, key, value) for key, value in settings.items()}
        results = {key: future.result() for key, future in futures.items()}
    for key, result in results.items():
        expected = settings[key].get("expect_error")
        if expected and (result["state"] != "FAILED" or expected not in result["error"]):
            raise RuntimeError(f"{key}: expected failure containing {expected!r}; got {result}")
        if not expected and result["state"] != "COMPLETED":
            raise RuntimeError(f"{key}: unexpected pipeline outcome {result}")
    return results
