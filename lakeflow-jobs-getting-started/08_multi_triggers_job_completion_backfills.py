# Databricks notebook source
# DBTITLE 1,08 — Multi-Trigger Orchestration, Upstream Job Completion & Backfills
# MAGIC %md
# MAGIC # 08 · Event-Driven Global Orders Orchestration: Multiple Triggers, Upstream Job Completion & Backfills
# MAGIC
# MAGIC **Why It's Useful:** A single job can now start from several independent signals. The `triggers` array (Beta, *Multiple Triggers* preview) starts a run when **any** active trigger evaluates to true, and every trigger carries its own `pause_status`, so you can pause the nightly cron without touching the file-arrival path. Backfills re-process a historical window by overriding job parameters instead of editing the job.
# MAGIC
# MAGIC ```
# MAGIC File Arrival (landing_orders/)        ──┐
# MAGIC Quartz cron (nightly, Europe/Paris)   ──┤
# MAGIC Table Update (raw_orders, ANY_UPDATED)──┼──► Global Orders Job ──► multi_trigger_backfill_audit
# MAGIC Periodic (6 HOURS, PAUSED)            ──┤
# MAGIC Backfill: job_parameters override     ──┘
# MAGIC ```
# MAGIC
# MAGIC **Schema notes (checked against the bundle JSON schema of the CLI in use):**
# MAGIC - `triggers` items are `TriggerConfiguration` objects: `file_arrival`, `schedule`, `table_update`, `periodic`, `model`, `sql_condition`, `continuous`, plus `pause_status`.
# MAGIC - `triggers` cannot be combined with the legacy `schedule`, `trigger`, or `continuous` fields.
# MAGIC - There is **no job-completion trigger type**. Upstream job completion is wired with a `run_job_task` in the upstream job, or by a `table_update` trigger on the table the upstream job writes.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Automating jobs with triggers](https://docs.databricks.com/aws/en/jobs/triggers)
# MAGIC - [Trigger jobs when new files arrive](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers)
# MAGIC - [Parameterize jobs](https://docs.databricks.com/aws/en/jobs/parameters)

# COMMAND ----------

import json
import re
from datetime import datetime, timedelta, timezone

from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}: {v}")

vol_path = f"/Volumes/{CATALOG}/{SCHEMA}/landing_orders"
orders_name = f"{CATALOG}.{SCHEMA}.raw_orders"
audit_fq = f"`{CATALOG}`.`{SCHEMA}`.multi_trigger_backfill_audit"

# COMMAND ----------

# DBTITLE 1,Step 1 — Validated Multi-Trigger Payload (Jobs API `triggers` array)
# MAGIC %md
# MAGIC ### Step 1: Build a Multi-Trigger Payload and Validate Its Shape
# MAGIC Four mixed trigger types, each with an independent `pause_status`. The periodic trigger is intentionally `PAUSED` to show that one paused trigger does not stop the others.

# COMMAND ----------

triggers_payload = [
    {
        "file_arrival": {
            "url": f"{vol_path}/",
            "wait_after_last_change_seconds": 60,
            "min_time_between_triggers_seconds": 300,
        },
        "pause_status": "UNPAUSED",
    },
    {
        "schedule": {
            "quartz_cron_expression": "0 0 2 * * ?",
            "timezone_id": "Europe/Paris",
        },
        "pause_status": "UNPAUSED",
    },
    {
        "table_update": {
            "table_names": [orders_name],
            "condition": "ANY_UPDATED",
            "wait_after_last_change_seconds": 120,
            "min_time_between_triggers_seconds": 600,
        },
        "pause_status": "UNPAUSED",
    },
    {
        "periodic": {"interval": 6, "unit": "HOURS"},
        "pause_status": "PAUSED",
    },
]

TRIGGER_TYPES = {"file_arrival", "schedule", "table_update", "periodic", "model", "sql_condition", "continuous"}
assert len(triggers_payload) <= 5, "Keep the triggers array small and explainable"
for t in triggers_payload:
    kinds = {k for k in t if k in TRIGGER_TYPES}
    assert len(kinds) == 1, f"Each trigger must declare exactly one type: {t}"
    assert t.get("pause_status") in ("PAUSED", "UNPAUSED")

print("Validated multi-trigger payload (JSON):")
print(json.dumps({"triggers": triggers_payload}, indent=2))
paused = [next(k for k in t if k in TRIGGER_TYPES) for t in triggers_payload if t["pause_status"] == "PAUSED"]
print(f"\n{len(triggers_payload)} triggers defined | paused independently: {paused}")

# COMMAND ----------

# DBTITLE 1,Step 2 — Simulate Multi-Trigger Firing with Debounce & Independent Pause
# MAGIC %md
# MAGIC ### Step 2: Simulate Which Triggers Fire (Debounce via `min_time_between_triggers_seconds`)
# MAGIC The simulation replays two days of synthetic signals. A trigger fires only when it is `UNPAUSED` and its last fire is older than `min_time_between_triggers_seconds`. Overlapping signals inside the debounce window coalesce into a single run.

# COMMAND ----------

base_day = datetime(2026, 12, 1, tzinfo=timezone.utc)
signals = []
for d in range(2):
    day = base_day + timedelta(days=d)
    signals += [
        (day + timedelta(hours=1), "schedule"),                    # nightly cron: 02:00 Europe/Paris = 01:00 UTC in December
        (day + timedelta(hours=9, minutes=15), "file_arrival"),     # first landing batch
        (day + timedelta(hours=9, minutes=17), "file_arrival"),     # second batch inside debounce -> coalesced
        (day + timedelta(hours=10), "table_update"),                # upstream commit to raw_orders
        (day + timedelta(hours=15), "file_arrival"),
        (day + timedelta(hours=16), "periodic"),                    # periodic is PAUSED -> must never fire
    ]
signals.sort(key=lambda s: s[0])

# Simulate debounce per trigger type (min_time_between_triggers_seconds from the payload above)
min_gap = {}
pause_map = {}
for t in triggers_payload:
    kind = next(k for k in t if k in TRIGGER_TYPES)
    pause_map[kind] = t["pause_status"]
    cfg = t.get(kind, {})
    min_gap[kind] = cfg.get("min_time_between_triggers_seconds", 0)

last_fire = {}
firing_log = []
for ts, kind in signals:
    if pause_map.get(kind) == "PAUSED":
        firing_log.append((ts, kind, "SUPPRESSED_PAUSED", "trigger paused; signal ignored"))
        continue
    prev = last_fire.get(kind)
    if prev is not None and (ts - prev).total_seconds() < min_gap.get(kind, 0):
        firing_log.append((ts, kind, "COALESCED", f"within {min_gap[kind]}s debounce window"))
        continue
    last_fire[kind] = ts
    firing_log.append((ts, kind, "FIRED", "run started (any-trigger OR)"))

for ts, kind, action, why in firing_log:
    print(f"{ts.strftime('%Y-%m-%d %H:%M')}Z  {kind:<13} {action:<17} {why}")

fired = [r for r in firing_log if r[2] == "FIRED"]
assert not any(r[1] == "periodic" for r in fired), "Paused periodic trigger must never fire"
print(f"\nRuns started: {len(fired)} | coalesced: {sum(1 for r in firing_log if r[2]=='COALESCED')} | suppressed (paused): {sum(1 for r in firing_log if r[2]=='SUPPRESSED_PAUSED')}")

# COMMAND ----------

# DBTITLE 1,Step 3 — Backfill Windows from raw_orders & Parameter Override Payload
# MAGIC %md
# MAGIC ### Step 3: Generate Daily Backfill Windows and `job_parameters` Overrides
# MAGIC A backfill run keeps the job definition unchanged and supplies one override per window. Each window's row counts come straight from `raw_orders`, so the backfill plan is grounded in real data.
# MAGIC
# MAGIC The request body shape `overrides.job_parameters` follows the brief. The Run-now request is not part of the bundle JSON schema, so it is printed for reference rather than validated by `bundle validate`.

# COMMAND ----------

window_rows = spark.sql(f"""
SELECT
  CAST(DATE(order_ts) AS STRING) AS window_date,
  COUNT(*) AS rows_in_window,
  ROUND(SUM(amount_usd), 2) AS gross_usd,
  SUM(CASE WHEN amount_usd <= 0 THEN 1 ELSE 0 END) AS invalid_rows
FROM `{CATALOG}`.`{SCHEMA}`.raw_orders
GROUP BY DATE(order_ts)
ORDER BY window_date
""").collect()

backfill_payloads = []
for r in window_rows:
    backfill_payloads.append({
        "window_date": r["window_date"],
        "request_body": {
            "overrides": {
                "job_parameters": {
                    "catalog": CATALOG,
                    "schema": SCHEMA,
                    "run_date": r["window_date"],
                    "min_order_usd": "250",
                }
            }
        },
        "rows_in_window": r["rows_in_window"],
        "gross_usd": r["gross_usd"],
        "invalid_rows": r["invalid_rows"],
    })

print(f"Generated {len(backfill_payloads)} daily backfill windows from raw_orders.")
print(json.dumps(backfill_payloads[0]["request_body"], indent=2))
total_rows = sum(w["rows_in_window"] for w in backfill_payloads)
assert total_rows == spark.table(f"`{CATALOG}`.`{SCHEMA}`.raw_orders").count(), "Windows must cover every row exactly once"
print(f"Coverage check passed: {total_rows} rows across windows.")

# COMMAND ----------

# DBTITLE 1,Step 4 — Write multi_trigger_backfill_audit (Delta)
# MAGIC %md
# MAGIC ### Step 4: Persist One Audit Trail for Firings and Backfill Windows

# COMMAND ----------

audit_ts = datetime.now(timezone.utc).isoformat()
audit_schema = StructType([
    StructField("audit_ts", StringType(), False),
    StructField("scenario", StringType(), False),
    StructField("trigger_type", StringType(), False),
    StructField("event_ref", StringType(), False),
    StructField("window_start", StringType(), True),
    StructField("window_end", StringType(), True),
    StructField("rows_in_window", LongType(), True),
    StructField("gross_usd", DoubleType(), True),
    StructField("action", StringType(), False),
])

audit_rows = []
for ts, kind, action, why in firing_log:
    audit_rows.append((audit_ts, "multi_trigger_simulation", kind, ts.strftime("%Y%m%dT%H%MZ"), None, None, None, None, action))
for w in backfill_payloads:
    audit_rows.append((audit_ts, "backfill_window", "job_parameters_override", f"run_date={w['window_date']}",
                       w["window_date"], w["window_date"], int(w["rows_in_window"]), float(w["gross_usd"]), "BACKFILL_QUEUED"))

spark.createDataFrame(audit_rows, schema=audit_schema).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(audit_fq)
df_audit = spark.table(audit_fq)
display(df_audit.groupBy("scenario", "action").count().orderBy("scenario", "action"))
assert df_audit.filter("scenario = 'backfill_window'").count() == len(backfill_payloads)
print(f"Wrote {df_audit.count()} audit rows to {audit_fq}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - Use the **`triggers` array** (Beta, Multiple Triggers preview) to start one job from several signals. A run starts when **any** active trigger fires.
# MAGIC - Give each trigger its own **`pause_status`** so you can pause one path (for example the periodic trigger) during an incident without touching the others.
# MAGIC - There is **no job-completion trigger type** in the schema. Chain upstream jobs with `run_job_task`, or use a **`table_update`** trigger on the table the upstream job writes.
# MAGIC - Use **`min_time_between_triggers_seconds`** and **`wait_after_last_change_seconds`** to debounce bursts so late files and commits coalesce into one run.
# MAGIC - Run **backfills** by overriding `job_parameters` per window (one request per day) rather than editing the job definition.
