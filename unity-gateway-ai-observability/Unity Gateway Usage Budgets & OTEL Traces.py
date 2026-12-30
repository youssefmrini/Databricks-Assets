# Databricks notebook source
# DBTITLE 1,Unity Gateway AI Governance, Smart Router Cost Simulation, Budgets & OTEL Traces (Advanced)
# MAGIC %md
# MAGIC # Unity Gateway: AI Governance, Smart Router Savings, Cost Budgets & Unified OTEL Traces
# MAGIC
# MAGIC As organizations deploy dozens of AI agents across Anthropic Claude, Google Gemini, OpenAI, and Llama, three governance blind spots emerge immediately: **untracked token spend**, **unmonitored PII leaks**, and **paying frontier-model prices for routine tasks**. **Databricks Unity Gateway (Mosaic AI Gateway)** solves all three with one governed endpoint and unified OpenTelemetry (`OTEL`) Delta trace tables.
# MAGIC
# MAGIC ```
# MAGIC Agents / Coding Assistants (Anthropic Messages API · OpenAI SDK)
# MAGIC    ──► Unity Gateway (Rate Limits · PII Guardrails · Smart Router · Token Budgets)
# MAGIC    ──► Unified OTEL Delta Traces (`gateway_otel_traces`)
# MAGIC    ──► Real-Time Budget Burn Alerts + p95 Latency + Smart Router Savings Calculator
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Mosaic AI Gateway](https://docs.databricks.com/aws/en/ai-gateway/)
# MAGIC - [AI Gateway usage tracking & guardrails](https://docs.databricks.com/aws/en/ai-gateway/usage-tracking)

# COMMAND ----------

# DBTITLE 1,Step 1 — Validate Parameters & Inspect Unified OTEL Gateway Traces
# MAGIC %md
# MAGIC ### Step 1: Inspect Multi-Model OpenTelemetry (`OTEL`) LLM Traces
# MAGIC Every request across `claude-opus`, `gemini-neon`, and `llama-3-70b` lands in a single governed Delta schema with token counts, latency, guardrail verdict, and USD cost.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

traces_fq = f"`{CATALOG}`.`{SCHEMA}`.gateway_otel_traces"
budget_fq = f"`{CATALOG}`.`{SCHEMA}`.gateway_cost_budget_report"

display(spark.sql(f"SELECT * FROM {traces_fq} ORDER BY trace_ts DESC LIMIT 10"))

# COMMAND ----------

# DBTITLE 1,Step 2 — Real-Time Per-Agent Cost, Token Budget Burn & PII Guardrail Audit
# MAGIC %md
# MAGIC ### Step 2: Compute Per-Agent Spend, p50/p95 Latency & Guardrail Block Rate
# MAGIC Materialize a Gold FinOps & governance report that tracks budget utilization and highlights agents triggering PII guardrail blocks (`BLOCKED_PII`).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {budget_fq} AS
SELECT
  agent_app,
  routed_model,
  COUNT(*) AS total_calls,
  SUM(input_tokens) AS total_input_tokens,
  SUM(output_tokens) AS total_output_tokens,
  SUM(input_tokens + output_tokens) AS total_tokens,
  ROUND(SUM(est_cost_usd), 4) AS total_cost_usd,
  SUM(CASE WHEN guardrail_status = 'BLOCKED_PII' THEN 1 ELSE 0 END) AS pii_blocks,
  ROUND(100.0 * SUM(CASE WHEN guardrail_status = 'BLOCKED_PII' THEN 1 ELSE 0 END) / COUNT(*), 1) AS block_rate_pct,
  CAST(PERCENTILE_APPROX(latency_ms, 0.50) AS INT) AS p50_latency_ms,
  CAST(PERCENTILE_APPROX(latency_ms, 0.95) AS INT) AS p95_latency_ms
FROM {traces_fq}
GROUP BY agent_app, routed_model
ORDER BY total_cost_usd DESC
""")

rep_df = spark.table(budget_fq)
display(rep_df)
assert rep_df.count() >= 3
pii_blocks = spark.sql(f"SELECT SUM(pii_blocks) AS b FROM {budget_fq}").collect()[0]["b"]
assert pii_blocks > 0, "Expected synthetic PII guardrail blocks to be audited"
print(f"Verified Unity Gateway FinOps & Guardrail report: {pii_blocks} PII blocks audited across agents.")

# COMMAND ----------

# DBTITLE 1,Step 3 — Smart Router Cost-Savings Analysis (Frontier-Only Baseline vs. Routed Mix)
# MAGIC %md
# MAGIC ### Step 3: Quantify Unity Gateway Smart Router Cost Savings in SQL
# MAGIC Compare actual routed USD spend against an all-frontier baseline (`$0.025/call`) to measure exact Smart Router cost reduction per agent!

# COMMAND ----------

savings_df = spark.sql(f"""
SELECT
  agent_app,
  COUNT(*) AS calls,
  ROUND(SUM(est_cost_usd), 4) AS actual_routed_usd,
  ROUND(COUNT(*) * 0.025, 4) AS all_frontier_baseline_usd,
  ROUND((COUNT(*) * 0.025) - SUM(est_cost_usd), 4) AS saved_usd,
  ROUND(100.0 * ((COUNT(*) * 0.025) - SUM(est_cost_usd)) / NULLIF(COUNT(*) * 0.025, 0), 1) AS savings_pct
FROM {traces_fq}
GROUP BY agent_app
ORDER BY saved_usd DESC
""")
display(savings_df)

# COMMAND ----------

# DBTITLE 1,Step 4 — Live Production Query Against system.ai_gateway.usage (Graceful Fallback)
# MAGIC %md
# MAGIC ### Step 4: Live Production Audit Against `system.ai_gateway.usage`
# MAGIC In production Databricks accounts, query `system.ai_gateway.usage` directly to attribute real-time model spend across every user, service principal, and coding agent.

# COMMAND ----------

try:
    gw_live = spark.sql("""
    SELECT endpoint_name, COUNT(*) AS requests, SUM(input_tokens + output_tokens) AS tokens
    FROM system.ai_gateway.usage
    WHERE event_time >= current_timestamp() - INTERVAL 7 DAYS
    GROUP BY endpoint_name
    ORDER BY requests DESC
    LIMIT 10
    """)
    print(f"[LIVE] system.ai_gateway.usage accessible ({gw_live.count()} endpoints)")
except Exception as ex:
    print(f"[INFO] system.ai_gateway.usage not enabled/granted in this sandbox ({type(ex).__name__}); query ready for production.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Centralize every LLM call behind Unity Gateway:** Govern Claude, Gemini, OpenAI, and Llama through one API with uniform PII guardrails, rate limits, and token budgets.
# MAGIC - **Cut agent LLM bills up to 40–50% with Smart Routing:** Route planning steps to frontier models while offloading deterministic tool/formatting steps to fast low-cost models — and verify savings directly in SQL.
# MAGIC - **Audit every trace in Delta Lake:** Unified OpenTelemetry tables turn LLM latency (`p50`/`p95`), PII blocks, and USD spend into standard SQL dashboards and Genie rooms.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all tables and remove `youssef_demo.unity_gateway_ai_observability`.
