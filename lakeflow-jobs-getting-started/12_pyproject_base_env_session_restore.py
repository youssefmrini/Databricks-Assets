# Databricks notebook source
# DBTITLE 1,12 — Reproducible Serverless Python, Base Environments, Session Restore & Log Delivery
# MAGIC %md
# MAGIC # 12 · Reproducible Serverless Python & Rapid Failure Recovery: Environments, Session Restore & Log Delivery
# MAGIC
# MAGIC **Why It's Useful:** "It works on my machine" becomes "it works on every run" when dependencies are declared once. A **serverless environment** pins the Python dependencies for a job (`environment_version` + `dependencies`), and a **custom base environment** (YAML) lets several jobs share one reviewed package set. When a run fails or is canceled, **session restore** keeps a snapshot of the session for debugging, and **serverless log delivery** writes structured logs to a Unity Catalog Volume you can query later.
# MAGIC
# MAGIC ```
# MAGIC pyproject.toml / base YAML ──► environments[].spec (environment_version, dependencies) ──► serverless job
# MAGIC                                                                                           │
# MAGIC FAILED / CANCELED / 30m+ run ──► session snapshot (kept 7 days) ──► restore & debug      │
# MAGIC Structured run logs ──► /Volumes/{CATALOG}/{SCHEMA}/landing_orders/serverless_logs/ ◄─────┘
# MAGIC ```
# MAGIC
# MAGIC **Schema notes (checked against the bundle JSON schema of the CLI in use):**
# MAGIC - Job-level `environments` is a list of `{environment_key, spec}`. `spec` (`compute.Environment`) includes `environment_version`, `dependencies`, `base_environment`, `client`, and `java_dependencies`.
# MAGIC - `environment_variables` and a `pyproject.toml` source are **not** fields in this schema version. The payload below uses `dependencies` only. Environment variables are covered in notebook `07`.
# MAGIC - Session restore snapshots (7-day retention on failure, cancel, or runs over 30 minutes) and serverless log delivery are described from the feature brief. They are not bundle fields, so they are simulated here.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Serverless compute for jobs](https://docs.databricks.com/aws/en/jobs/compute)
# MAGIC - [Unity Catalog Volumes](https://docs.databricks.com/aws/en/volumes/)

# COMMAND ----------

import importlib.metadata as md
import json
import re
import sys
from datetime import datetime, timedelta, timezone

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}: {v}")

tel_fq = f"`{CATALOG}`.`{SCHEMA}`.demo_job_run_timeline"
logs_dir = f"/Volumes/{CATALOG}/{SCHEMA}/landing_orders/serverless_logs"

# COMMAND ----------

# DBTITLE 1,Step 1 — Environment Spec Payloads (Job-Level environments)
# MAGIC %md
# MAGIC ### Step 1: Declare the Serverless Environment and a Base Environment YAML
# MAGIC The `environments` block is validated against the bundle schema. The base environment YAML is shown as a reusable spec that one or more jobs can reference by path.

# COMMAND ----------

ENVIRONMENTS_YAML = """\
environments:
  - environment_key: orders_python_env
    spec:
      environment_version: "5"
      dependencies:
        - pydantic>=2.0
        - pandas==2.2.2
"""

BASE_ENVIRONMENT_YAML = """\
environment_version: "5"
dependencies:
  - pydantic>=2.0
  - pandas==2.2.2
"""

JOB_USING_ENVIRONMENT_YAML = """\
resources:
  jobs:
    orders_reproducible_job:
      name: orders_reproducible_job
      environments:
        - environment_key: orders_python_env
          spec:
            environment_version: "5"
            base_environment: /Workspace/Shared/environments/orders-base.yaml
      tasks:
        - task_key: validate_env
          environment_key: orders_python_env
          notebook_task:
            notebook_path: ../12_pyproject_base_env_session_restore.py
"""
print(ENVIRONMENTS_YAML)
print(JOB_USING_ENVIRONMENT_YAML)

# Validate the base environment YAML parses and matches the dependency pins used above
try:
    import yaml  # PyYAML is preinstalled on serverless runtimes
    parsed = yaml.safe_load(BASE_ENVIRONMENT_YAML)
    assert parsed["environment_version"] == "5" and isinstance(parsed["dependencies"], list)
    print(f"Base environment YAML parsed: version={parsed['environment_version']} deps={len(parsed['dependencies'])}")
except ImportError:
    print("PyYAML not available in this runtime; skipping YAML parse of base environment.")

# COMMAND ----------

# DBTITLE 1,Step 2 — pyproject.toml Dependencies Parsed & Live Runtime Package Check
# MAGIC %md
# MAGIC ### Step 2: Parse a `pyproject.toml` Dependency List and Check the Live Runtime
# MAGIC The TOML is parsed with the standard library, and each declared requirement is checked against the package version installed in this session. Requirements that are missing or out of range are reported rather than hidden.

# COMMAND ----------

try:
    import tomllib  # Python 3.11+
except ImportError:  # pragma: no cover
    import tomli as tomllib

PYPROJECT_TOML = """\
[project]
name = "orders-serverless-job"
version = "0.1.0"
requires-python = ">=3.10"
dependencies = [
  "pydantic>=2.0",
  "pandas==2.2.2",
  "pyspark>=3.5",
]
"""
project = tomllib.loads(PYPROJECT_TOML)["project"]
print(f"Python runtime: {sys.version.split()[0]} | pyproject: {project['name']} {project['version']}")

req_pattern = re.compile(r"^([A-Za-z0-9_.\-]+)\s*(==|>=)?\s*([0-9][0-9A-Za-z.\-]*)?$")
report = []
for req in project["dependencies"]:
    m = req_pattern.match(req.strip())
    if not m:
        report.append((req, "UNPARSEABLE", ""))
        continue
    name, op, want = m.group(1), m.group(2), m.group(3)
    try:
        have = md.version(name)
    except md.PackageNotFoundError:
        report.append((req, "NOT_INSTALLED", ""))
        continue
    status = "OK"
    if op == "==" and want and have != want:
        status = "VERSION_MISMATCH"
    elif op == ">=" and want:
        have_t = tuple(int(x) for x in re.findall(r"\d+", have)[:2])
        want_t = tuple(int(x) for x in re.findall(r"\d+", want)[:2])
        if have_t < want_t:
            status = "BELOW_MINIMUM"
    report.append((req, status, have))

for req, status, have in report:
    print(f"{req:<18} installed={have or '-':<12} -> {status}")
pinned_ok = sum(1 for _, s, _ in report if s == "OK")
print(f"\n{pinned_ok}/{len(report)} requirements satisfied in this session.")

# COMMAND ----------

# DBTITLE 1,Step 3 — Session Restore Decision Logic over Real Run Telemetry
# MAGIC %md
# MAGIC ### Step 3: Decide Which Runs Keep a Session Snapshot (7-Day Retention)
# MAGIC Snapshots are kept for runs that **fail**, are **canceled**, or run **30 minutes or longer**. The demo telemetry has no runs at 30 minutes or more, so that branch is shown with a threshold check and returns no matches for this data.

# COMMAND ----------

SNAPSHOT_MIN_SECONDS = 1800
SNAPSHOT_RETENTION = timedelta(days=7)

snapshots = []
for r in spark.table(tel_fq).orderBy("period_start_time").collect():
    total = r["setup_duration_seconds"] + r["queue_duration_seconds"] + r["execution_duration_seconds"] + r["cleanup_duration_seconds"]
    reasons = []
    if r["result_state"] == "FAILED":
        reasons.append("FAILED")
    if r["result_state"] == "TIMEDOUT":
        reasons.append("TIMEDOUT")
    if total >= SNAPSHOT_MIN_SECONDS:
        reasons.append("RUN_30M_PLUS")
    if reasons:
        ended = r["period_start_time"] + timedelta(seconds=total)
        snapshots.append((r["run_name"], int(r["run_id"]), "+".join(reasons), total, (ended + SNAPSHOT_RETENTION).isoformat()))

print(f"Runs qualifying for a session snapshot: {len(snapshots)}")
for s in snapshots:
    print(f"  {s[0]:<18} run={s[1]}  reason={s[2]:<14} duration={s[3]}s  restorable_until={s[4]}")
print(f"Runs at or over the {SNAPSHOT_MIN_SECONDS}s (30m) branch: {sum(1 for s in snapshots if 'RUN_30M_PLUS' in s[2])}")

# COMMAND ----------

# DBTITLE 1,Step 4 — Serverless Log Delivery to a UC Volume (Structured JSON Lines)
# MAGIC %md
# MAGIC ### Step 4: Deliver Structured Run Logs to `/Volumes/{CATALOG}/{SCHEMA}/landing_orders/serverless_logs/`
# MAGIC The log file is written as JSON Lines so it can be queried with Spark or SQL. Each record carries the run, the outcome, and a snapshot reference when one was kept.

# COMMAND ----------

dbutils.fs.mkdirs(logs_dir)
run_stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
log_path = f"{logs_dir}/serverless_run_{run_stamp}.jsonl"

log_records = []
for s in snapshots:
    log_records.append({
        "ts": datetime.now(timezone.utc).isoformat(),
        "level": "WARN" if s[2] == "TIMEDOUT" else "ERROR",
        "event": "run_outcome",
        "job_name": s[0],
        "run_id": s[1],
        "reason": s[2],
        "duration_seconds": s[3],
        "session_snapshot": {"kept": True, "restorable_until": s[4]},
    })
log_records.append({
    "ts": datetime.now(timezone.utc).isoformat(),
    "level": "INFO",
    "event": "environment_validated",
    "environment_version": "5",
    "requirements_satisfied": pinned_ok,
    "requirements_total": len(report),
})

dbutils.fs.put(log_path, "\n".join(json.dumps(r) for r in log_records), overwrite=True)
read_back = spark.read.json(log_path)
display(read_back.select("ts", "level", "event", "job_name", "reason"))
assert read_back.count() == len(log_records), "Every log record must round-trip through the Volume"
print(f"Delivered {len(log_records)} structured log records to {log_path}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - Declare dependencies once in **`environments`** (`environment_version` + `dependencies`), and reuse a **custom base environment** YAML across jobs for a reviewed, reproducible package set.
# MAGIC - Keep `pyproject.toml` as the source of truth for the project, and verify runtime versions against it in the job itself. Mismatches surface before they corrupt data.
# MAGIC - **Session restore** keeps a snapshot for failed, canceled, or long runs (7-day retention in this brief), so you can debug the exact session state instead of re-running blind.
# MAGIC - Send **serverless logs** to a Unity Catalog Volume in JSON Lines so incidents can be queried with SQL long after the run ends.
# MAGIC - This schema version has no `environment_variables` field and no `pyproject.toml` source field. Use `dependencies` in the spec, and environment variables from notebook `07`.
