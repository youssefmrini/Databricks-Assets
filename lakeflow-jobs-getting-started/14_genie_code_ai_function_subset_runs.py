# Databricks notebook source
# DBTITLE 1,14 — Agentic Pipelines, Surgical DAG Subset Runs, Date Arithmetic & SCD2 System Tables
# MAGIC %md
# MAGIC # 14 · Agentic Data Pipelines & Surgical DAG Execution: AI Tasks, Subset Runs & `system.lakeflow` Catalogs
# MAGIC
# MAGIC **Why It's Useful:** Two skills make a large DAG manageable. **AI tasks** put model calls (`ai_classify`, `ai_extract`, `ai_parse_document`) inside a pipeline, processed incrementally so only new documents are billed. **Subset runs** (`+task`, `task+`, `+task+`) re-execute just the slice of the graph that matters, and **date arithmetic** (`{{(job.start_time - 1.day).iso_date}}`) keeps those reruns pointed at the right data window. The **`system.lakeflow`** tables keep a versioned (SCD2) catalog of every job and task, so you can see the graph as it was at any point in time.
# MAGIC
# MAGIC ```
# MAGIC system.lakeflow.jobs / job_tasks (SCD2) ──► agentic_task_catalog (Delta)
# MAGIC Master job DAG ──► +task (upstream) | task+ (downstream) | +task+ (both)
# MAGIC ai_classify / ai_extract (SQL) ──► incremental document processing
# MAGIC {{(job.start_time - 1.day).iso_date}} ──► yesterday's window on every rerun
# MAGIC ```
# MAGIC
# MAGIC **Schema notes (checked against the bundle JSON schema of the CLI in use):**
# MAGIC - The schema has no `ai_function_task` type. AI functions run as SQL inside notebook or `sql_task` tasks.
# MAGIC - Genie Code autonomous tasks are **not** a task type in this schema. The closest types, `ai_runtime_task` and `gen_ai_compute_task`, serve other purposes, so no YAML is printed for Genie Code.
# MAGIC - Subset run selectors and the `system.lakeflow` tables are not part of the bundle schema. Subset selectors are applied in the Jobs UI or API, and the tables are queried live.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Configure and edit tasks](https://docs.databricks.com/aws/en/jobs/configure-task)
# MAGIC - [Repair failed job runs](https://docs.databricks.com/aws/en/jobs/repair-job-failures)
# MAGIC - [Jobs system tables reference](https://docs.databricks.com/aws/en/admin/system-tables/jobs)

# COMMAND ----------

import re
from collections import deque
from datetime import datetime, timedelta, timezone

from pyspark.sql.types import StructType, StructField, StringType, BooleanType, IntegerType

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}: {v}")

catalog_fq = f"`{CATALOG}`.`{SCHEMA}`.agentic_task_catalog"

# COMMAND ----------

# DBTITLE 1,Step 1 — Live SCD2 Catalog from system.lakeflow.jobs & job_tasks (Graceful Fallback)
# MAGIC %md
# MAGIC ### Step 1: Query the Current Version of Each Job and Its Task Graph
# MAGIC `system.lakeflow.jobs` is SCD2, so each job appears once per change. The query keeps the latest version per job. If access is restricted, the notebook prints a hint and continues with the local DAG in Step 2.

# COMMAND ----------

try:
    current_jobs = spark.sql("""
        SELECT job_id, name, change_time FROM (
          SELECT job_id, name, change_time,
                 ROW_NUMBER() OVER (PARTITION BY workspace_id, job_id ORDER BY change_time DESC) AS rn
          FROM system.lakeflow.jobs
        ) WHERE rn = 1
        ORDER BY name
        LIMIT 20
    """)
    display(current_jobs)
    print(f"Queried current SCD2 versions from system.lakeflow.jobs ({current_jobs.count()} rows shown).")
except Exception as exc:
    print(f"system.lakeflow.jobs skipped (grant SELECT on system.lakeflow to enable): {str(exc)[:180]}")

try:
    task_graph = spark.sql("""
        SELECT job_id, task_key, depends_on_keys
        FROM (
          SELECT job_id, task_key, depends_on_keys, delete_time,
                 ROW_NUMBER() OVER (PARTITION BY workspace_id, job_id, task_key ORDER BY change_time DESC) AS rn
          FROM system.lakeflow.job_tasks
        ) WHERE rn = 1 AND delete_time IS NULL
        ORDER BY job_id, task_key
        LIMIT 50
    """)
    display(task_graph)
    print(f"Queried current task graph from system.lakeflow.job_tasks ({task_graph.count()} rows shown).")
except Exception as exc:
    print(f"system.lakeflow.job_tasks skipped (grant SELECT on system.lakeflow to enable): {str(exc)[:180]}")

# COMMAND ----------

# DBTITLE 1,Step 2 — Master Job DAG & Subset Run Selectors (+task, task+, +task+)
# MAGIC %md
# MAGIC ### Step 2: Traverse the Master Job DAG for Subset Runs
# MAGIC The DAG below mirrors `resources/lakeflow_jobs_master_job.yml`, including the new tasks `08` through `14`.
# MAGIC - `+task` runs the task and everything it depends on (**upstream**).
# MAGIC - `task+` runs the task and everything that depends on it (**downstream**).
# MAGIC - `+task+` runs both directions.

# COMMAND ----------

DAG = {
    "setup_sample_data": [],
    "control_flow_demo": ["setup_sample_data"],
    "event_triggers_demo": ["setup_sample_data"],
    "parameters_and_task_values_demo": ["control_flow_demo"],
    "serverless_observability_demo": ["control_flow_demo", "event_triggers_demo", "parameters_and_task_values_demo"],
    "quality_gate_branch": ["control_flow_demo"],
    "run_escalation_subjob": ["quality_gate_branch"],
    "security_acls_secrets_demo": ["setup_sample_data"],
    "env_vars_ops_backlog_demo": ["setup_sample_data"],
    "multi_triggers_backfill_demo": ["setup_sample_data"],
    "health_rules_timeouts_demo": ["setup_sample_data"],
    "notifications_routing_demo": ["setup_sample_data"],
    "budget_policies_finops_demo": ["setup_sample_data"],
    "pyproject_env_session_demo": ["setup_sample_data"],
    "powerbi_jar_alerts_demo": ["setup_sample_data"],
    "genie_code_subset_runs_demo": ["setup_sample_data"],
}
assert len(DAG) == 16, "Master job has 16 tasks after adding 08 through 14"

DOWNSTREAM = {t: [] for t in DAG}
for t, deps in DAG.items():
    for d in deps:
        DOWNSTREAM[d].append(t)


def upstream_closure(task):
    seen, queue = set(), deque(DAG[task])
    while queue:
        n = queue.popleft()
        if n not in seen:
            seen.add(n)
            queue.extend(DAG[n])
    return seen


def downstream_closure(task):
    seen, queue = set(), deque(DOWNSTREAM[task])
    while queue:
        n = queue.popleft()
        if n not in seen:
            seen.add(n)
            queue.extend(DOWNSTREAM[n])
    return seen


def select_subset(selector):
    m = re.fullmatch(r"(\+?)([A-Za-z0-9_]+)(\+?)", selector.strip())
    if not m or m.group(2) not in DAG:
        raise ValueError(f"Unknown selector: {selector}")
    left, task, right = m.group(1) == "+", m.group(2), m.group(3) == "+"
    selected = {task}
    if left:
        selected |= upstream_closure(task)
    if right:
        selected |= downstream_closure(task)
    return selected


for selector in ["+control_flow_demo", "control_flow_demo+", "+serverless_observability_demo+", "+setup_sample_data+"]:
    chosen = select_subset(selector)
    print(f"{selector:<34} -> {len(chosen):>2} tasks: {sorted(chosen)}")

assert select_subset("+serverless_observability_demo") == {"serverless_observability_demo", "control_flow_demo", "event_triggers_demo", "parameters_and_task_values_demo", "setup_sample_data"}
assert select_subset("setup_sample_data+") == set(DAG), "setup_sample_data+ selects the task plus every downstream task"

# COMMAND ----------

# DBTITLE 1,Step 3 — Dynamic Date Arithmetic Evaluated Locally
# MAGIC %md
# MAGIC ### Step 3: Evaluate `{{(job.start_time - 1.day).iso_date}}` the Way the Scheduler Will
# MAGIC The Jobs engine resolves the template at run time. The expression below reproduces the same calculation, so you can check which window a rerun will target before you start it.

# COMMAND ----------

DATE_TEMPLATE = "{{(job.start_time - 1.day).iso_date}}"
assert re.fullmatch(r"\{\{\(job\.start_time - 1\.day\)\.iso_date\}\}", DATE_TEMPLATE)

simulated_start = datetime.now(timezone.utc)
resolved_window = (simulated_start - timedelta(days=1)).date().isoformat()
print(f"Template:              {DATE_TEMPLATE}")
print(f"Simulated job.start_time: {simulated_start.isoformat()}")
print(f"Resolved run_date:     {resolved_window}")

RERUN_YAML = """\
- task_key: nightly_extract
  notebook_task:
    notebook_path: ../03_job_parameters_and_task_values.py
    base_parameters:
      run_date: "{{(job.start_time - 1.day).iso_date}}"
"""
print(RERUN_YAML)

# COMMAND ----------

# DBTITLE 1,Step 4 — AI Functions with Incremental Processing
# MAGIC %md
# MAGIC ### Step 4: Run `ai_classify` and `ai_extract` on Sample Orders, Processing Only New Items
# MAGIC The classification and extraction run as SQL AI functions. Incremental processing keeps a set of already-processed keys so each rerun only calls the model for new documents. The `ai_parse_document` call follows the same pattern on file paths.

# COMMAND ----------

sample_orders = [
    ("ORD-20003", "Customer wants to return 3 units of SKU-303 because the streaming tier arrived damaged."),
    ("ORD-20004", "Please resend the invoice for the Unity Governance Module order placed last week."),
    ("ORD-20005", "Ship the Lakehouse Analytics Suite to the Paris warehouse by Friday."),
]

processed_keys = set()   # in production, persist this as a Delta table keyed by order_id
new_items = [o for o in sample_orders if o[0] not in processed_keys]
print(f"Incremental batch: {len(new_items)} new of {len(sample_orders)} items")

ai_available = True
try:
    for order_id, text in new_items:
        row = spark.sql(f"""
            SELECT ai_classify('{text.replace(chr(39), chr(39)*2)}', ARRAY('shipping', 'billing', 'returns', 'refund')) AS category
        """).collect()[0]
        print(f"{order_id}: ai_classify -> {row['category']}")
        processed_keys.add(order_id)
except Exception as exc:
    ai_available = False
    print(f"AI functions unavailable on this workspace (enable Foundation Model API access): {str(exc)[:160]}")
    for order_id, _ in new_items:
        processed_keys.add(order_id)

AI_PARSE_INCREMENTAL_SQL = """\
-- Incremental pattern: parse only files not yet in the processed table
MERGE INTO parsed_docs AS t
USING (
  SELECT path, ai_parse_document(content) AS parsed
  FROM new_landed_files
  WHERE path NOT IN (SELECT path FROM parsed_docs)
) AS s
ON t.path = s.path
WHEN NOT MATCHED THEN INSERT *
"""
print(AI_PARSE_INCREMENTAL_SQL)

# COMMAND ----------

# DBTITLE 1,Step 5 — Persist agentic_task_catalog (Delta)
# MAGIC %md
# MAGIC ### Step 5: Write a Task Catalog that Combines the DAG with Subset Selectors

# COMMAND ----------

catalog_schema = StructType([
    StructField("task_key", StringType(), False),
    StructField("depends_on", StringType(), False),
    StructField("upstream_closure_size", IntegerType(), False),
    StructField("downstream_closure_size", IntegerType(), False),
    StructField("selector_plus_task", StringType(), False),
    StructField("selector_task_plus", StringType(), False),
    StructField("ai_task", BooleanType(), False),
    StructField("ai_available_in_run", BooleanType(), False),
])
AI_TASK_KEYS = {"genie_code_subset_runs_demo"}
catalog_rows = []
for task, deps in DAG.items():
    up = upstream_closure(task)
    down = downstream_closure(task)
    catalog_rows.append((
        task,
        ", ".join(deps) if deps else "(none)",
        len(up),
        len(down),
        f"+{task}  ->  {len(up) + 1} tasks",
        f"{task}+  ->  {len(down) + 1} tasks",
        task in AI_TASK_KEYS,
        bool(ai_available) if task in AI_TASK_KEYS else False,
    ))

spark.createDataFrame(catalog_rows, schema=catalog_schema).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(catalog_fq)
display(spark.table(catalog_fq).orderBy("task_key"))
assert spark.table(catalog_fq).count() == len(DAG)
print(f"Wrote {len(DAG)} task catalog rows to {catalog_fq} at {datetime.now(timezone.utc).isoformat()}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - Run **AI tasks** as SQL AI functions (`ai_classify`, `ai_extract`, `ai_parse_document`) and process **incrementally**, so only new items are sent to the model.
# MAGIC - Use **subset runs** to rerun a slice of the DAG: **`+task`** for the task and its upstream, **`task+`** for the task and its downstream, and **`+task+`** for both.
# MAGIC - Use **`{{(job.start_time - 1.day).iso_date}}`** so every rerun targets the right window without manual edits.
# MAGIC - **`system.lakeflow.jobs`** and **`job_tasks`** are SCD2 tables. Keep the latest version per job for the current graph, and use the history to see how the graph changed.
# MAGIC - The bundle schema has no `ai_function_task` type and no Genie Code task type in this version. Use SQL AI functions in notebooks, and configure Genie Code tasks in the UI.
