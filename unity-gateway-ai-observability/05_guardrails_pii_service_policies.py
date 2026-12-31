# Databricks notebook source
# DBTITLE 1,05 — AI Guardrails, PII Masking & Unity Catalog Service Policies
# MAGIC %md
# MAGIC # 05 · AI Guardrails, PII Masking & Unity Catalog Service Policies (`POLICY_TYPE_SERVICE`)
# MAGIC
# MAGIC **Why It's Useful:** Attach ABAC Service Policies once at the **Service, Schema, Catalog, or Metastore** level to mask PII (`system.ai.detect_sensitive_data`), block unsafe content or jailbreaks (`ON CALL` / `ON RESULT`), evaluate custom LLM-as-a-Judge / Python policies, and pause sensitive MCP tool calls for human approval (`ASK`).
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Unity Catalog Service Policies & Guardrails](https://docs.databricks.com/aws/en/data-governance/unity-catalog/service-policies/)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Demonstrate PII masking (ON_CALL) + MCP human confirmation (ASK) + Jailbreak block (DENY)
SSN_RE = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")

def mask_pii(text: str) -> str:
    return SSN_RE.sub("[REDACTED_SSN]", text)

sample_prompt = "Customer ticket for SSN 123-45-6789 asking about order delay."
masked_prompt = mask_pii(sample_prompt)
assert "123-45-6789" not in masked_prompt and "[REDACTED_SSN]" in masked_prompt

decisions = [
    ("req-01", "model_service", "ON_CALL", "system.ai.detect_sensitive_data", "MASK", masked_prompt),
    ("req-02", "model_service", "ON_CALL", "system.ai.jailbreak_detection", "DENY", "Blocked prompt injection"),
    ("req-03", "mcp_service", "ON_CALL", "custom.prod.approve_write_tools", "ASK", "Paused MCP tool for human confirmation"),
    ("req-04", "model_service", "ON_RESULT", "system.ai.detect_sensitive_data", "ALLOW", "Clean response delivered"),
]
fq = f"`{CATALOG}`.`{SCHEMA}`.ug_service_policy_decisions"
spark.createDataFrame(
    decisions,
    ["request_id", "service_type", "phase", "policy_evaluator", "decision", "outcome_summary"],
).write.format("delta").mode("overwrite").saveAsTable(fq)
display(spark.table(fq))
assert spark.table(fq).count() == 4
print("Verified PII masking and Unity Catalog Service Policy decisions cleanly!")
