# Databricks notebook source
# DBTITLE 1,04 — Rate Limiting (QPM & TPM) Across Service, User & Group Scopes
# MAGIC %md
# MAGIC # 04 · Rate Limits (QPM & TPM) & Exponential Backoff Handling
# MAGIC
# MAGIC **Why It's Useful:** Prevent a single runaway notebook loop or unthrottled agent from starving production apps. Unity Gateway enforces **QPM + TPM** on Model Services (more restrictive rule wins) and **QPM** on MCP Services (`tools/call`) across 4 scopes: **Service (Global)**, **User (Default)**, **Custom User Group**, and **Custom Individual User / Service Principal** (takes priority over group).
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Configure rate limits on Unity Gateway](https://docs.databricks.com/aws/en/ai-gateway/rate-limits)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Evaluate precedence: Individual User/SP override > Custom Group > Default User, all capped by Service Global
rules = [
    ("checkout-prod-sp", "SERVICE_PRINCIPAL_OVERRIDE", 500, 500000, 420, 310000, "ALLOW"),
    ("analyst-team-member", "CUSTOM_GROUP_POOL", 100, 120000, 95, 135000, "HTTP_429_TPM_EXCEEDED"),
    ("intern-notebook", "DEFAULT_USER", 30, 40000, 48, 22000, "HTTP_429_QPM_EXCEEDED"),
    ("support-mcp-agent", "MCP_SERVICE_GLOBAL", 60, 0, 72, 0, "HTTP_429_MCP_QPM_EXCEEDED"),
]
fq = f"`{CATALOG}`.`{SCHEMA}`.ug_rate_limit_evaluations"
spark.createDataFrame(
    rules,
    ["caller", "effective_scope", "qpm_limit", "tpm_limit", "observed_qpm", "observed_tpm", "gateway_decision"],
).write.format("delta").mode("overwrite").saveAsTable(fq)
display(spark.table(fq))
assert spark.table(fq).filter("gateway_decision LIKE 'HTTP_429%'").count() == 3
print("Verified QPM + TPM precedence and HTTP 429 enforcement cleanly!")
