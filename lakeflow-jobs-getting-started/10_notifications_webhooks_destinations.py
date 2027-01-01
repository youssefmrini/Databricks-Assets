# Databricks notebook source
# DBTITLE 1,10 — Notification Destinations, Webhooks & Zero-Noise Incident Routing
# MAGIC %md
# MAGIC # 10 · Zero-Noise Incident Routing: Notification Destinations, Webhooks & Smart Muting
# MAGIC
# MAGIC **Why It's Useful:** On-call fatigue comes from alerts that do not need a human. Route each signal to the right destination (Slack, Teams, PagerDuty, ServiceNow, Asana, or a generic OAuth 2.0 webhook), and **mute** the noise: skipped runs, canceled runs, and intermediate retry attempts that will succeed. Page only when a failure survives its final attempt.
# MAGIC
# MAGIC ```
# MAGIC Run event (FAILED / TIMEDOUT / SKIPPED / CANCELED / over duration threshold)
# MAGIC      │
# MAGIC      ├─ SKIPPED or CANCELED ──► MUTED (no_alert_for_skipped_runs / no_alert_for_canceled_runs)
# MAGIC      ├─ FAILED, attempt < max  ──► MUTED (alert_on_last_attempt: true)
# MAGIC      ├─ FAILED, final attempt  ──► on_failure ──► Slack / Teams (Genie App)
# MAGIC      ├─ repeated final failures ──► on_failure ──► ServiceNow / PagerDuty (escalation)
# MAGIC      └─ over duration limit    ──► on_duration_warning_threshold_exceeded ──► PagerDuty / Asana
# MAGIC ```
# MAGIC
# MAGIC **Schema notes (checked against the bundle JSON schema of the CLI in use):**
# MAGIC - Job-level `webhook_notifications` supports `on_start`, `on_success`, `on_failure`, `on_duration_warning_threshold_exceeded`, and `on_streaming_backlog_exceeded`. Each entry is a notification destination **`id`**.
# MAGIC - Destinations (Slack, Teams, PagerDuty, ServiceNow, Asana, OAuth 2.0 webhooks) are created in workspace notification settings. The job config references them by ID only. No secrets or URLs belong in the job definition.
# MAGIC - Job-level `notification_settings` and task-level `notification_settings` carry the muting flags.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Add notifications on a job](https://docs.databricks.com/aws/en/jobs/notifications)
# MAGIC - [Configure and edit tasks](https://docs.databricks.com/aws/en/jobs/configure-task)

# COMMAND ----------

import json
import re
from datetime import datetime, timezone

from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}: {v}")

tel_fq = f"`{CATALOG}`.`{SCHEMA}`.demo_job_run_timeline"
audit_fq = f"`{CATALOG}`.`{SCHEMA}`.notification_routing_audit"

# COMMAND ----------

# DBTITLE 1,Step 1 — Validated Webhook & Muting Payloads (Job and Task Level)
# MAGIC %md
# MAGIC ### Step 1: Webhook Destinations and Smart Muting in the Job Definition
# MAGIC Destination IDs are placeholders on purpose. Replace them with the IDs of your own notification destinations.

# COMMAND ----------

JOB_NOTIFICATIONS_YAML = """\
notification_settings:
  no_alert_for_skipped_runs: true
  no_alert_for_canceled_runs: true
webhook_notifications:
  on_failure:
    - id: REPLACE-WITH-SLACK-DESTINATION-ID
  on_duration_warning_threshold_exceeded:
    - id: REPLACE-WITH-PAGERDUTY-DESTINATION-ID
  on_streaming_backlog_exceeded:
    - id: REPLACE-WITH-SERVICENOW-DESTINATION-ID
"""

TASK_NOTIFICATIONS_YAML = """\
tasks:
  - task_key: orders_ingest
    max_retries: 2
    notification_settings:
      alert_on_last_attempt: true
      no_alert_for_skipped_runs: true
      no_alert_for_canceled_runs: true
    webhook_notifications:
      on_failure:
        - id: REPLACE-WITH-SLACK-DESTINATION-ID
"""
print(JOB_NOTIFICATIONS_YAML)
print(TASK_NOTIFICATIONS_YAML)

# Build the on_failure webhook payload as a Python structure for the audit trail
ROUTES = {
    "on_failure": {"destination": "SLACK_OR_TEAMS_GENIE_APP", "placeholder_id": "REPLACE-WITH-SLACK-DESTINATION-ID"},
    "on_duration_warning_threshold_exceeded": {"destination": "PAGERDUTY", "placeholder_id": "REPLACE-WITH-PAGERDUTY-DESTINATION-ID"},
    "escalation": {"destination": "SERVICENOW", "placeholder_id": "REPLACE-WITH-SERVICENOW-DESTINATION-ID"},
}
webhook_on_failure = {"webhook_notifications": {"on_failure": [{"id": ROUTES["on_failure"]["placeholder_id"]}]}}
print("Validated on_failure webhook payload:")
print(json.dumps(webhook_on_failure, indent=2))
assert all(isinstance(x["id"], str) and x["id"] for x in webhook_on_failure["webhook_notifications"]["on_failure"])

# COMMAND ----------

# DBTITLE 1,Step 2 — Simulate Muting & Escalation Routing from Real Run Telemetry
# MAGIC %md
# MAGIC ### Step 2: Route Each Run Event Through the Muting Rules
# MAGIC Real runs come from `demo_job_run_timeline`. The demo table has no skipped or canceled runs, so two **synthetic** events are added to show those rules in action. Retry behavior assumes `max_retries: 1` (two attempts) and `retry_on_timeout: false`.

# COMMAND ----------

MAX_ATTEMPTS = 2
DURATION_LIMIT_SEC = 900
ESCALATION_THRESHOLD = 2  # final-attempt failures in the observed window

events = []
for r in spark.table(tel_fq).orderBy("period_start_time").collect():
    total = r["setup_duration_seconds"] + r["queue_duration_seconds"] + r["execution_duration_seconds"] + r["cleanup_duration_seconds"]
    events.append({"job": r["run_name"], "run_id": int(r["run_id"]), "state": r["result_state"], "duration": total, "synthetic": False})
events += [
    {"job": "job_orders_etl", "run_id": 9901, "state": "SKIPPED", "duration": 0, "synthetic": True},
    {"job": "job_gold_finance", "run_id": 9902, "state": "CANCELED", "duration": 42, "synthetic": True},
]

final_failures = {}
routed = []
for e in events:
    job, state = e["job"], e["state"]
    if state in ("FAILED", "TIMEDOUT"):
        attempts = MAX_ATTEMPTS if state == "FAILED" else 1   # timeouts are not retried (retry_on_timeout: false)
        for attempt in range(1, attempts + 1):
            if attempt < attempts:
                routed.append((job, e["run_id"], state, attempt, attempts, "MUTED", "NONE", "alert_on_last_attempt: retry pending"))
            else:
                final_failures[job] = final_failures.get(job, 0) + 1
                if final_failures[job] >= ESCALATION_THRESHOLD:
                    routed.append((job, e["run_id"], state, attempt, attempts, "ESCALATE", "SERVICENOW", f"{final_failures[job]} final-attempt failures"))
                else:
                    routed.append((job, e["run_id"], state, attempt, attempts, "ALERT", "SLACK_OR_TEAMS_GENIE_APP", "on_failure after final attempt"))
    elif state == "SKIPPED":
        routed.append((job, e["run_id"], state, 1, 1, "MUTED", "NONE", "no_alert_for_skipped_runs: true"))
    elif state == "CANCELED":
        routed.append((job, e["run_id"], state, 1, 1, "MUTED", "NONE", "no_alert_for_canceled_runs: true"))
    elif state == "SUCCEEDED":
        if e["duration"] > DURATION_LIMIT_SEC:
            routed.append((job, e["run_id"], state, 1, 1, "ALERT", "PAGERDUTY", "on_duration_warning_threshold_exceeded"))
        else:
            routed.append((job, e["run_id"], state, 1, 1, "SILENT", "NONE", "healthy run"))

for row in routed:
    print(f"{row[0]:<18} run={row[1]} {row[2]:<9} attempt {row[3]}/{row[4]}  {row[5]:<8} -> {row[6]:<26} ({row[7]})")

alerts = sum(1 for r in routed if r[5] in ("ALERT", "ESCALATE"))
muted = sum(1 for r in routed if r[5] == "MUTED")
print(f"\nEvents: {len(routed)} | pages/alerts: {alerts} | muted: {muted}")
assert muted >= 3, "Expected retries plus skipped and canceled events to be muted"

# COMMAND ----------

# DBTITLE 1,Step 3 — Persist notification_routing_audit (Delta)
# MAGIC %md
# MAGIC ### Step 3: Persist the Routing Audit for Review

# COMMAND ----------

audit_schema = StructType([
    StructField("audit_ts", StringType(), False),
    StructField("job_name", StringType(), False),
    StructField("run_id", LongType(), False),
    StructField("result_state", StringType(), False),
    StructField("attempt", LongType(), False),
    StructField("max_attempts", LongType(), False),
    StructField("decision", StringType(), False),
    StructField("destination_type", StringType(), False),
    StructField("rule_applied", StringType(), False),
    StructField("synthetic_event", BooleanType(), False),
])
audit_ts = datetime.now(timezone.utc).isoformat()
rows = []
for (job, run_id, state, attempt, max_att, decision, dest, why) in routed:
    rows.append((audit_ts, job, run_id, state, attempt, max_att, decision, dest, why,
                 run_id >= 9900))  # synthetic events use run ids 99xx

spark.createDataFrame(rows, schema=audit_schema).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(audit_fq)
display(spark.table(audit_fq).groupBy("decision").count())
print(f"Wrote {len(rows)} routing decisions to {audit_fq}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - Route notifications per **event** with `webhook_notifications` (`on_failure`, `on_duration_warning_threshold_exceeded`, `on_streaming_backlog_exceeded`). Each entry references a **destination ID**, so no credentials live in the job.
# MAGIC - Use **OAuth 2.0 webhooks**, **Slack/Teams Genie Apps**, **PagerDuty**, **ServiceNow**, or **Asana** as destinations. Create them once in workspace notification settings and reuse them across jobs.
# MAGIC - Mute noise with **`no_alert_for_skipped_runs`** and **`no_alert_for_canceled_runs`** at job or task level.
# MAGIC - Set **`alert_on_last_attempt: true`** on a task so intermediate retries stay silent and only a final failure pages someone.
# MAGIC - Escalate repeated final failures to an incident system such as ServiceNow, and keep chat channels for single failures.
