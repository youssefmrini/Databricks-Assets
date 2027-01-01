# Databricks notebook source
# DBTITLE 1,09 — Job Health Rules, Duration Anomaly Guard, Timeouts & Retry Policies
# MAGIC %md
# MAGIC # 09 · Production SLA Reliability & Anomaly Guard: Health Rules, Timeouts, Retries & Backoff
# MAGIC
# MAGIC **Why It's Useful:** Health rules turn raw run telemetry into an explicit SLA contract. A job health rule compares a metric (`RUN_DURATION_SECONDS`, `STREAMING_BACKLOG_BYTES`, `STREAMING_BACKLOG_RECORDS`, `STREAMING_BACKLOG_SECONDS`, `STREAMING_BACKLOG_FILES`) against a threshold, so breaches surface before users notice. Pair them with task **timeouts** and **retry policies** so a slow or flaky task fails fast and recovers on its own.
# MAGIC
# MAGIC ```
# MAGIC demo_job_run_timeline ──► duration z-score (fleet-wide) ──┐
# MAGIC                       ──► failure rate (last 25 runs)  ──┼──► job_health_evaluations
# MAGIC job_ops_health_checks ──► streaming backlog rules      ──┘
# MAGIC ```
# MAGIC
# MAGIC **Schema notes (checked against the bundle JSON schema of the CLI in use):**
# MAGIC - Job-level `health.rules` supports `metric`, `op` (only `GREATER_THAN`), and `value`.
# MAGIC - The schema has no failure-rate rule and no standard-deviation rule. Both are computed in this notebook and written to the audit table.
# MAGIC - Task-level fields are `max_retries`, `min_retry_interval_millis`, `retry_on_timeout`, `timeout_seconds`, and `health`.
# MAGIC - Continuous jobs expose `task_retry_mode` (`NEVER` or `ON_FAILURE`). The schema has no exponential-backoff field, so backoff is not modeled here.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Configure and edit tasks](https://docs.databricks.com/aws/en/jobs/configure-task)
# MAGIC - [Notifications and monitoring](https://docs.databricks.com/aws/en/jobs/notifications)
# MAGIC - [Parameterize jobs](https://docs.databricks.com/aws/en/jobs/parameters)

# COMMAND ----------

import math
import re
import statistics
from datetime import datetime, timezone

from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, BooleanType

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}: {v}")

tel_fq = f"`{CATALOG}`.`{SCHEMA}`.demo_job_run_timeline"
ops_fq = f"`{CATALOG}`.`{SCHEMA}`.job_ops_health_checks"
eval_fq = f"`{CATALOG}`.`{SCHEMA}`.job_health_evaluations"

# Health-rule thresholds used in this notebook (mirrors the YAML in Step 2)
RUN_DURATION_LIMIT_SEC = 900
FAILURE_RATE_LIMIT = 0.5          # failure rate > 50% across the last 25 runs
FAILURE_WINDOW = 25
Z_SCORE_LIMIT = 2.0               # > 2 standard deviations from the fleet mean

# COMMAND ----------

# DBTITLE 1,Step 1 — Per-Run Duration, Fleet z-Score & Failure Rate (Real Telemetry)
# MAGIC %md
# MAGIC ### Step 1: Compute Duration Anomalies and Failure Rates from `demo_job_run_timeline`
# MAGIC Total run duration is `setup + queue + execution + cleanup`. The z-score uses the sample standard deviation across all runs in the window, and the failure rate uses the last 25 runs per job.

# COMMAND ----------

runs = spark.table(tel_fq).orderBy("period_start_time").collect()
durations = []
for r in runs:
    total = r["setup_duration_seconds"] + r["queue_duration_seconds"] + r["execution_duration_seconds"] + r["cleanup_duration_seconds"]
    durations.append(total)

mean_d = statistics.mean(durations)
std_d = statistics.stdev(durations)   # sample standard deviation
print(f"Fleet duration: mean={mean_d:.1f}s  sample_std={std_d:.1f}s  runs={len(durations)}")

by_job = {}
for r in runs:
    by_job.setdefault(r["run_name"], []).append(r)

eval_rows = []
for job_name, job_runs in by_job.items():
    last_25 = job_runs[-FAILURE_WINDOW:]
    failed = sum(1 for r in last_25 if r["result_state"] in ("FAILED", "TIMEDOUT"))
    failure_rate = failed / len(last_25)
    job_breach = failure_rate > FAILURE_RATE_LIMIT
    for r in job_runs:
        total = r["setup_duration_seconds"] + r["queue_duration_seconds"] + r["execution_duration_seconds"] + r["cleanup_duration_seconds"]
        z = (total - mean_d) / std_d if std_d else 0.0
        duration_breach = total > RUN_DURATION_LIMIT_SEC
        anomaly = abs(z) > Z_SCORE_LIMIT
        verdict = "OK"
        if duration_breach or anomaly or job_breach:
            verdict = "BREACH"
        if r["result_state"] in ("FAILED", "TIMEDOUT"):
            verdict = "BREACH" if verdict == "BREACH" else "WARN"
        eval_rows.append((job_name, int(r["run_id"]), r["trigger_type"], r["result_state"], int(total),
                          round(z, 3), round(failure_rate, 3), bool(duration_breach), bool(anomaly),
                          bool(job_breach), "RUN_DURATION_SECONDS" if duration_breach else "NONE", verdict))

for row in eval_rows:
    print(f"{row[0]:<18} run={row[1]} {row[3]:<10} total={row[4]:>4}s  z={row[5]:>6}  fail_rate={row[6]:.2f}  verdict={row[11]}")

anomalies = [r for r in eval_rows if r[8]]
print(f"\nRuns beyond {Z_SCORE_LIMIT} sigma: {len(anomalies)} -> {[r[1] for r in anomalies]}")

# COMMAND ----------

# DBTITLE 1,Step 2 — Validated Health Rules & Streaming Backlog Evaluation
# MAGIC %md
# MAGIC ### Step 2: Declare Job Health Rules (YAML) and Evaluate Streaming Backlog Rows
# MAGIC The `health` block below uses the `JobsHealthRule` shape from the bundle schema. Streaming backlog observations come from the `job_ops_health_checks` table created in notebook `07`.

# COMMAND ----------

HEALTH_RULES_YAML = """\
health:
  rules:
    - metric: RUN_DURATION_SECONDS
      op: GREATER_THAN
      value: 900
    - metric: STREAMING_BACKLOG_BYTES
      op: GREATER_THAN
      value: 104857600
    - metric: STREAMING_BACKLOG_RECORDS
      op: GREATER_THAN
      value: 1000000
    - metric: STREAMING_BACKLOG_SECONDS
      op: GREATER_THAN
      value: 300
    - metric: STREAMING_BACKLOG_FILES
      op: GREATER_THAN
      value: 500
"""
print(HEALTH_RULES_YAML)

valid_metrics = {"RUN_DURATION_SECONDS", "STREAMING_BACKLOG_BYTES", "STREAMING_BACKLOG_RECORDS", "STREAMING_BACKLOG_SECONDS", "STREAMING_BACKLOG_FILES"}
declared = re.findall(r"metric: (\S+)", HEALTH_RULES_YAML)
assert set(declared) <= valid_metrics and all(op == "GREATER_THAN" for op in re.findall(r"op: (\S+)", HEALTH_RULES_YAML))

try:
    backlog = spark.table(ops_fq).filter("health_metric LIKE 'STREAMING_BACKLOG%'")
    display(backlog)
    for r in backlog.collect():
        status = "BREACH" if r["observed_value"] > r["threshold_value"] else "OK"
        print(f"{r['job_name']:<24} {r['health_metric']:<24} observed={r['observed_value']} threshold={r['threshold_value']} -> {status}")
except Exception as exc:
    print(f"job_ops_health_checks not found (run notebook 07 first): {str(exc)[:160]}")

# COMMAND ----------

# DBTITLE 1,Step 3 — Timeouts, Retries & Notification Suppression (Task-Level YAML)
# MAGIC %md
# MAGIC ### Step 3: Timeouts & Retry Policies, with a Data-Driven Timeout Suggestion
# MAGIC The suggestion is a simple heuristic: observed worst-case execution time plus 25% headroom. It is a starting point for review, not a hard rule.

# COMMAND ----------

# Illustrative configured timeouts per job (what the job definition currently says)
CONFIGURED_TIMEOUT_SEC = {"job_orders_etl": 600, "job_gold_finance": 900, "job_ml_features": 600}

suggestions = []
for job_name, job_runs in by_job.items():
    worst_exec = max(r["execution_duration_seconds"] for r in job_runs)
    current_timeout = CONFIGURED_TIMEOUT_SEC.get(job_name, 900)
    suggested = int(math.ceil(worst_exec * 1.25 / 60.0) * 60)
    suggestions.append((job_name, worst_exec, current_timeout, suggested))

for job_name, worst_exec, current_timeout, suggested in suggestions:
    flag = "RAISE" if suggested > current_timeout else "OK"
    print(f"{job_name:<18} worst_exec={worst_exec:>4}s  configured_timeout={current_timeout}s  suggested={suggested}s  -> {flag}")

TASK_POLICY_YAML = """\
tasks:
  - task_key: gold_finance_refresh
    timeout_seconds: 1200
    max_retries: 2
    min_retry_interval_millis: 60000
    retry_on_timeout: false
    health:
      rules:
        - metric: RUN_DURATION_SECONDS
          op: GREATER_THAN
          value: 900
    notification_settings:
      alert_on_last_attempt: true
      no_alert_for_skipped_runs: true
      no_alert_for_canceled_runs: true
"""
print(TASK_POLICY_YAML)

CONTINUOUS_YAML = """\
continuous:
  pause_status: UNPAUSED
  task_retry_mode: ON_FAILURE
"""
print(CONTINUOUS_YAML)

# COMMAND ----------

# DBTITLE 1,Step 4 — Write job_health_evaluations (Delta)
# MAGIC %md
# MAGIC ### Step 4: Persist Health Evaluations for Dashboards and Alerts

# COMMAND ----------

eval_schema = StructType([
    StructField("job_name", StringType(), False),
    StructField("run_id", LongType(), False),
    StructField("trigger_type", StringType(), False),
    StructField("result_state", StringType(), False),
    StructField("total_duration_seconds", LongType(), False),
    StructField("duration_z_score", DoubleType(), False),
    StructField("job_failure_rate_last_25", DoubleType(), False),
    StructField("duration_breach", BooleanType(), False),
    StructField("duration_anomaly", BooleanType(), False),
    StructField("job_failure_rate_breach", BooleanType(), False),
    StructField("breached_rule", StringType(), False),
    StructField("verdict", StringType(), False),
])
spark.createDataFrame(eval_rows, schema=eval_schema).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(eval_fq)
df_eval = spark.table(eval_fq)
display(df_eval.groupBy("job_name", "verdict").count().orderBy("job_name", "verdict"))
assert df_eval.count() == len(runs), "Every run must receive one evaluation row"
print(f"Wrote {df_eval.count()} health evaluations to {eval_fq} evaluated at {datetime.now(timezone.utc).isoformat()}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - **Health rules** are the SLA contract for a job: `RUN_DURATION_SECONDS` for long runs and `STREAMING_BACKLOG_*` for stalled streams. The bundle schema only supports `GREATER_THAN` for these metrics.
# MAGIC - Use **failure-rate** and **z-score** checks as complementary signals. Compute them over `system.lakeflow.job_run_timeline` for production, as this notebook does on the demo table.
# MAGIC - Set **`timeout_seconds`** from observed worst-case runtimes with headroom, and treat a timeout as a signal to investigate, not to keep raising.
# MAGIC - Use **`max_retries`** with `min_retry_interval_millis` for transient failures, and **`retry_on_timeout: false`** so a hung task does not retry forever.
# MAGIC - Set **`alert_on_last_attempt: true`** so on-call is paged only after the final retry fails. Continuous jobs use **`task_retry_mode`** (`NEVER` or `ON_FAILURE`) instead.
