# Databricks notebook source
# DBTITLE 1,11 — Serverless Budget Policies, Spend Attribution & FinOps Chargeback
# MAGIC %md
# MAGIC # 11 · Data Engineering FinOps & Chargeback: Budget Policies, Spend Attribution & Thresholds
# MAGIC
# MAGIC **Why It's Useful:** Serverless jobs are easy to start and easy to overspend. A **budget policy** attaches tags to serverless job usage, and those tags flow into `system.billing.usage` (`custom_tags`), so cost can be charged back to the owning cost center or team. Budget delegation (Budget Manager and Budget Viewer) lets finance see spend without giving engineers access to change the policy.
# MAGIC
# MAGIC ```
# MAGIC Budget policy (custom_tags: cost_center, team)
# MAGIC        │  attached to job via budget_policy_id
# MAGIC        ▼
# MAGIC Serverless job runs ──► system.billing.usage (custom_tags) ──► Chargeback by cost center
# MAGIC        │                                                    └─► Budget status (daily / monthly thresholds)
# MAGIC        └─► demo_job_run_timeline (dbus_consumed) ──► jobs_finops_chargeback (Delta)
# MAGIC ```
# MAGIC
# MAGIC **Schema notes (checked against the bundle JSON schema of the CLI in use):**
# MAGIC - Job-level `budget_policy_id` attaches the policy. Use it instead of tagging each task by hand.
# MAGIC - Budget roles, daily and monthly thresholds, and the Spend Status API are **not part of the bundle schema**. They are described here from the feature brief and need to be confirmed in the account console or API docs.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Monitor costs with system tables](https://docs.databricks.com/aws/en/admin/system-tables/billing)
# MAGIC - [Serverless compute for jobs](https://docs.databricks.com/aws/en/jobs/compute)

# COMMAND ----------

import re
from datetime import datetime, timezone

from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}: {v}")

tel_fq = f"`{CATALOG}`.`{SCHEMA}`.demo_job_run_timeline"
chargeback_fq = f"`{CATALOG}`.`{SCHEMA}`.jobs_finops_chargeback"

# COMMAND ----------

# DBTITLE 1,Step 1 — Live Spend from system.billing.usage (Graceful Fallback)
# MAGIC %md
# MAGIC ### Step 1: Query `system.billing.usage` Grouped by `custom_tags`
# MAGIC Runs when your workspace has access to the billing system tables. If access is restricted, the notebook prints a hint and continues with the demo telemetry in Step 2.

# COMMAND ----------

try:
    live_spend = spark.sql("""
        SELECT
          usage_date,
          COALESCE(custom_tags['cost_center'], 'untagged') AS cost_center,
          sku_name,
          ROUND(SUM(usage_quantity), 2) AS dbus
        FROM system.billing.usage
        WHERE billing_origin_product = 'JOBS'
          AND usage_date >= date_sub(current_date(), 30)
        GROUP BY usage_date, COALESCE(custom_tags['cost_center'], 'untagged'), sku_name
        ORDER BY usage_date DESC
        LIMIT 50
    """)
    display(live_spend)
    print("Queried live system.billing.usage grouped by custom_tags['cost_center'].")
except Exception as exc:
    print(f"Live system.billing.usage skipped (grant SELECT on system.billing to enable): {str(exc)[:180]}")

# COMMAND ----------

# DBTITLE 1,Step 2 — Chargeback by Cost Center & Team from Job Telemetry
# MAGIC %md
# MAGIC ### Step 2: Attribute DBUs to Cost Centers and Compute Wasted Spend
# MAGIC Each job maps to a cost center and team through the tags a budget policy would apply. Wasted DBUs are the DBUs consumed by `FAILED` or `TIMEDOUT` runs. Monthly budgets below are **illustrative** DBU allowances for this demo, not real figures.

# COMMAND ----------

TEAM_TAGS = {
    "job_orders_etl":    {"cost_center": "CC-1001", "team": "data-eng-ingest"},
    "job_gold_finance":  {"cost_center": "CC-2002", "team": "finance-analytics"},
    "job_ml_features":   {"cost_center": "CC-3003", "team": "ml-platform"},
}
MONTHLY_BUDGET_DBU = {"CC-1001": 25.0, "CC-2002": 40.0, "CC-3003": 20.0}   # illustrative allowances
WARN_AT = 0.80
OVER_AT = 1.00

runs = spark.table(tel_fq).collect()
agg = {}
for r in runs:
    tags = TEAM_TAGS.get(r["run_name"], {"cost_center": "untagged", "team": "unassigned"})
    key = (tags["cost_center"], tags["team"])
    entry = agg.setdefault(key, {"runs": 0, "dbus": 0.0, "wasted": 0.0})
    entry["runs"] += 1
    entry["dbus"] += float(r["dbus_consumed"])
    if r["result_state"] in ("FAILED", "TIMEDOUT"):
        entry["wasted"] += float(r["dbus_consumed"])

total_dbus = sum(v["dbus"] for v in agg.values())
chargeback_rows = []
for (cc, team), v in sorted(agg.items()):
    budget = MONTHLY_BUDGET_DBU.get(cc, 0.0)
    utilization = (v["dbus"] / budget) if budget else 0.0
    if utilization >= OVER_AT:
        status = "OVER_BUDGET"
    elif utilization >= WARN_AT:
        status = "WARN"
    else:
        status = "OK"
    waste_pct = (v["wasted"] / v["dbus"] * 100) if v["dbus"] else 0.0
    share_pct = (v["dbus"] / total_dbus * 100) if total_dbus else 0.0
    chargeback_rows.append((cc, team, int(v["runs"]), round(v["dbus"], 2), round(v["wasted"], 2),
                            round(waste_pct, 1), round(share_pct, 1), budget, round(utilization * 100, 1), status))

for row in chargeback_rows:
    print(f"{row[0]} {row[1]:<18} runs={row[2]}  dbus={row[3]:>6}  wasted={row[4]:>5} ({row[5]}%)  share={row[6]}%  util={row[8]}%  -> {row[9]}")

print(f"\nFleet total: {round(total_dbus, 2)} DBUs across {len(runs)} runs.")
assert abs(sum(r[3] for r in chargeback_rows) - round(total_dbus, 2)) < 0.05, "Chargeback must reconcile to the telemetry total"

# COMMAND ----------

# DBTITLE 1,Step 3 — Budget Policy Attachment, Tags & Delegation (Reference Payloads)
# MAGIC %md
# MAGIC ### Step 3: Attach a Budget Policy to the Job and Delegate Visibility
# MAGIC The placeholder below must be replaced with a real budget policy ID. The key pattern is that the policy, not each task, carries the cost-center tags.

# COMMAND ----------

BUDGET_POLICY_YAML = """\
resources:
  jobs:
    orders_finops_job:
      name: orders_finops_job
      budget_policy_id: REPLACE-WITH-BUDGET-POLICY-ID
      performance_target: STANDARD
      tasks:
        - task_key: nightly_chargeback
          notebook_task:
            notebook_path: ../11_budget_policies_spend_attribution.py
"""
print(BUDGET_POLICY_YAML)
print("Budget delegation roles (from the feature brief; confirm in account console):")
print("  Budget Manager  -> create and edit budget policies and thresholds")
print("  Budget Viewer   -> read spend and budget status without changing policies")
print("Daily and monthly thresholds: review as a status in this notebook's output table, and in the billing dashboards.")

# COMMAND ----------

# DBTITLE 1,Step 4 — Write jobs_finops_chargeback (Delta)
# MAGIC %md
# MAGIC ### Step 4: Persist the Chargeback Table for Finance Dashboards

# COMMAND ----------

chargeback_schema = StructType([
    StructField("cost_center", StringType(), False),
    StructField("team", StringType(), False),
    StructField("run_count", LongType(), False),
    StructField("total_dbus", DoubleType(), False),
    StructField("wasted_dbus", DoubleType(), False),
    StructField("waste_pct", DoubleType(), False),
    StructField("share_pct", DoubleType(), False),
    StructField("monthly_budget_dbus", DoubleType(), False),
    StructField("utilization_pct", DoubleType(), False),
    StructField("budget_status", StringType(), False),
])
spark.createDataFrame(chargeback_rows, schema=chargeback_schema).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(chargeback_fq)
display(spark.table(chargeback_fq))
assert spark.table(chargeback_fq).count() == len(chargeback_rows)
print(f"Wrote {len(chargeback_rows)} chargeback rows to {chargeback_fq} at {datetime.now(timezone.utc).isoformat()}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - Attach a **budget policy** (`budget_policy_id`) to the job so its `custom_tags` flow into **`system.billing.usage`**, and charge back by cost center or team.
# MAGIC - Query **`system.billing.usage`** grouped by `custom_tags` for live attribution. Keep a graceful fallback for workspaces where billing tables are restricted.
# MAGIC - Track **wasted DBUs** from `FAILED` and `TIMEDOUT` runs. Failed spend is often the cheapest optimization target.
# MAGIC - Separate **change rights** (Budget Manager) from **visibility** (Budget Viewer) so finance can watch spend without editing the policy.
# MAGIC - Put **daily and monthly thresholds** in front of owners early (WARN at 80%, OVER at 100% in this notebook) so budgets are a conversation, not a surprise invoice.
