# Databricks notebook source
# DBTITLE 1,10 — Departmental AI Chargeback, Spend Controls & Request Tags
# MAGIC %md
# MAGIC # 10 · Departmental AI Chargeback & Hard Spend Guardrails: AI Spend Controls + Service & Request Tags
# MAGIC
# MAGIC **Use case:** Finance charges AI usage back to departments. Each team gets a **shared monthly budget** per use case and a **daily per-user threshold**. Crossing a threshold triggers a warning, a webhook or an email, or a **hard block** on new requests. Service tags (`endpoint_tags`) and request tags (`Databricks-Ai-Gateway-Request-Tags`) carry the cost center on every call.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [AI Gateway usage tracking](https://docs.databricks.com/aws/en/ai-gateway/usage-tracking)
# MAGIC - [AI Gateway cost table](https://docs.databricks.com/aws/en/ai-gateway/cost-table)
# MAGIC - [Coding agent quickstart (`ug` CLI)](https://docs.databricks.com/aws/en/ai-gateway/coding-agent-quickstart)

# COMMAND ----------

import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1 · Chargeback map: agent app to cost center, plus budgets
# MAGIC The traces in `gateway_otel_traces` do not carry a user or cost center. The notebook derives a **synthetic user** per trace from a stable hash, and maps each `agent_app` to a cost center. The budgets are **scaled to demo volume** (the synthetic traces total well under one dollar), so the thresholds produce realistic WARN and BLOCK states.

# COMMAND ----------

COST_CENTERS = [
    # agent_app, cost_center, owning_team, monthly_budget_usd (demo scale)
    ("devrel-video-agent", "CC-DEVREL-100", "Developer Relations", 0.25),
    ("support-rag-bot", "CC-SUPPORT-200", "Customer Support", 0.20),
    ("sql-copilot", "CC-DATA-300", "Data Platform", 0.30),
]
DAILY_USER_LIMIT_USD = 0.08   # per synthetic user, per day (demo scale)
WARN_THRESHOLD = 0.80          # 80% of budget -> warning, webhook or email
HARD_BLOCK_THRESHOLD = 1.00    # 100% of budget -> hard block on new requests
N_SYNTHETIC_USERS = 6

cc_df = spark.createDataFrame(
    [(a, c, t, float(b)) for a, c, t, b in COST_CENTERS],
    ["agent_app", "cost_center", "owning_team", "monthly_budget_usd"],
)
display(cc_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 · Burn-rate alerts per synthetic user (daily) and per use case (monthly)
# MAGIC Both grains use the same status logic: `OK` below 80%, `WARN` from 80%, `HARD_BLOCK` at 100% or more.

# COMMAND ----------

traces = (
    spark.table(f"`{CATALOG}`.`{SCHEMA}`.gateway_otel_traces")
    .withColumn("synthetic_user", F.concat(F.lit("user-"), F.pmod(F.hash("trace_id"), F.lit(N_SYNTHETIC_USERS)).cast("string")))
    .join(cc_df.select("agent_app", "cost_center", "owning_team"), "agent_app")
)


def status_col(burn):
    return (
        F.when(burn >= HARD_BLOCK_THRESHOLD, F.lit("HARD_BLOCK"))
        .when(burn >= WARN_THRESHOLD, F.lit("WARN"))
        .otherwise(F.lit("OK"))
    )


user_daily = (
    traces.groupBy(F.to_date("trace_ts").alias("period"), "synthetic_user", "agent_app", "cost_center")
    .agg(F.sum("est_cost_usd").alias("spent_usd"))
    .withColumn("grain", F.lit("user_daily"))
    .withColumn("subject_id", F.col("synthetic_user"))
    .withColumn("budget_usd", F.lit(DAILY_USER_LIMIT_USD))
    .withColumn("burn_pct", F.round(F.col("spent_usd") / F.col("budget_usd") * 100, 1))
    .withColumn("status", status_col(F.col("spent_usd") / F.col("budget_usd")))
)

use_case_monthly = (
    traces.groupBy(F.trunc("trace_ts", "month").alias("period"), "agent_app", "cost_center")
    .agg(F.sum("est_cost_usd").alias("spent_usd"))
    .join(cc_df.select("agent_app", "monthly_budget_usd"), "agent_app")
    .withColumn("grain", F.lit("use_case_monthly"))
    .withColumn("subject_id", F.col("agent_app"))
    .withColumn("synthetic_user", F.lit(None).cast("string"))
    .withColumn("budget_usd", F.col("monthly_budget_usd"))
    .withColumn("burn_pct", F.round(F.col("spent_usd") / F.col("budget_usd") * 100, 1))
    .withColumn("status", status_col(F.col("spent_usd") / F.col("budget_usd")))
    .drop("monthly_budget_usd")
)

COLS = ["grain", "period", "subject_id", "synthetic_user", "agent_app", "cost_center", "spent_usd", "budget_usd", "burn_pct", "status"]
budget_report = user_daily.select(*COLS).unionByName(use_case_monthly.select(*COLS))
display(budget_report.orderBy("grain", "period", "subject_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 · Probe the system cost tables (graceful fallback)
# MAGIC `system.ai_gateway.cost` and `system.ai_gateway.external_model_spend` may not be enabled for every workspace. The probe reports what is visible and the notebook keeps running either way.

# COMMAND ----------

def probe_table(name):
    try:
        sampled = spark.table(name).limit(5).count()
        return f"AVAILABLE (sampled {sampled} rows)"
    except Exception as e:
        return f"UNAVAILABLE: {str(e).splitlines()[0][:160]}"


probes = [(t, probe_table(t)) for t in ["system.ai_gateway.cost", "system.ai_gateway.external_model_spend"]]
display(spark.createDataFrame(probes, ["system_table", "probe_result"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4 · Write `gateway_budget_chargeback`
# MAGIC The table is the chargeback feed for finance. Each row is one daily user threshold or one monthly use-case budget, with cost center and status.

# COMMAND ----------

fq = f"`{CATALOG}`.`{SCHEMA}`.gateway_budget_chargeback"
(
    budget_report.withColumn("computed_at", F.current_timestamp())
    .write.format("delta").mode("overwrite").saveAsTable(fq)
)
display(spark.table(fq).orderBy("grain", "period", "subject_id"))

# COMMAND ----------

chargeback = spark.table(fq)
per_cc = (
    chargeback.filter("grain = 'use_case_monthly'")
    .groupBy("cost_center", "agent_app")
    .agg(
        F.round(F.sum("spent_usd"), 6).alias("monthly_spend_usd"),
        F.max(F.when(F.col("status") == "HARD_BLOCK", 2).when(F.col("status") == "WARN", 1).otherwise(0)).alias("worst_status_rank"),
    )
    .withColumn("worst_status", F.when(F.col("worst_status_rank") == 2, "HARD_BLOCK").when(F.col("worst_status_rank") == 1, "WARN").otherwise("OK"))
    .drop("worst_status_rank")
    .orderBy("cost_center")
)
display(per_cc)
assert chargeback.filter("grain = 'use_case_monthly'").count() == len(COST_CENTERS)
assert chargeback.filter("grain = 'user_daily'").select("synthetic_user").distinct().count() <= N_SYNTHETIC_USERS
assert chargeback.filter("status IS NULL").count() == 0

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5 · Tag every call so chargeback works at the source
# MAGIC Two tag layers carry the cost center:
# MAGIC - **Service tags (`endpoint_tags`):** fixed per endpoint, for example the owning team of a shared endpoint.
# MAGIC - **Request tags (`Databricks-Ai-Gateway-Request-Tags`):** set per call by the client, for example the cost center of the calling app.
# MAGIC - **Per-request `usage_context`:** structured context that rides along with the request for chargeback reporting.
# MAGIC
# MAGIC The header value below is an **example format**. Confirm the accepted syntax in the usage tracking docs before rolling it out.

# COMMAND ----------

example_headers = {
    "Databricks-Ai-Gateway-Request-Tags": "cost_center=CC-DATA-300,agent_app=sql-copilot",
}
example_body_fragment = {
    "usage_context": {"agent_app": "sql-copilot", "cost_center": "CC-DATA-300", "owning_team": "Data Platform"},
}
print("Request header:", example_headers)
print("Per-request usage_context:", example_body_fragment)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6 · Hard guardrails and reporting with the `ug` CLI
# MAGIC ```bash
# MAGIC ug usage --all            # spend by user, endpoint and tag
# MAGIC ```
# MAGIC Budget actions (warning, webhook, email or hard block) are configured in the AI Spend Controls page. Read the current state through the Spend Status API. Use the `status` column in `gateway_budget_chargeback` as the source of truth for alerts that feed Slack or email.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Two budget grains:** a daily per-user threshold stops runaway usage, and a monthly per-use-case budget controls departmental spend.
# MAGIC - **Graduated response:** `WARN` at 80% notifies the owner, `HARD_BLOCK` at 100% stops new requests.
# MAGIC - **Tags make chargeback automatic:** service tags, request tags and `usage_context` put the cost center on every call.
# MAGIC - **Finance-ready output:** `gateway_budget_chargeback` lists each cost center with spend, budget, burn rate and status.
# MAGIC - **Graceful with system tables:** `system.ai_gateway.cost` and `system.ai_gateway.external_model_spend` are probed, not assumed.
