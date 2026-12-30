# Databricks notebook source
# DBTITLE 1,Unity Gateway — Real-Time Usage, Budgets, Smart Router & OTEL Traces
# MAGIC %md
# MAGIC # Unity Gateway: AI Governance, Real-Time Cost Budgets, Smart Routing & Unified OTEL Traces
# MAGIC Govern every LLM call (Anthropic Messages API, OpenAI, Gemini, Llama, coding agents) in one place with rate limits, PII guardrails, token budgets, and unified OpenTelemetry Delta trace tables.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Mosaic AI Gateway](https://docs.databricks.com/aws/en/ai-gateway/)

# COMMAND ----------

import re
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# COMMAND ----------

# DBTITLE 1,1. Compute Real-Time Cost, Guardrail Block Rate & p95 Latency per Agent & Model
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.gateway_cost_budget_report AS
SELECT
  agent_app,
  routed_model,
  COUNT(*) AS total_calls,
  SUM(input_tokens + output_tokens) AS total_tokens,
  ROUND(SUM(est_cost_usd), 4) AS total_cost_usd,
  SUM(CASE WHEN guardrail_status = 'BLOCKED_PII' THEN 1 ELSE 0 END) AS pii_blocks,
  CAST(PERCENTILE_APPROX(latency_ms, 0.95) AS INT) AS p95_latency_ms
FROM `{CATALOG}`.`{SCHEMA}`.gateway_otel_traces
GROUP BY agent_app, routed_model
ORDER BY total_cost_usd DESC
""")
rep = spark.table(f"`{CATALOG}`.`{SCHEMA}`.gateway_cost_budget_report")
display(rep)
assert rep.count() >= 3
print("Verified Unity Gateway budget & OTEL trace report cleanly. Run 99_cleanup.py when done.")
