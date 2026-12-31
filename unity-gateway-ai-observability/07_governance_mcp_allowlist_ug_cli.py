# Databricks notebook source
# DBTITLE 1,07 — Governance, MCP Tool Prefix Allowlists & Coding Agents via ug CLI
# MAGIC %md
# MAGIC # 07 · Governance, MCP Tool Filtering & Coding Agents (`ug` CLI)
# MAGIC
# MAGIC **Why It's Useful:** Govern Claude Code, Codex CLI, Gemini CLI, GitHub Copilot CLI, OpenCode, and Pi centrally through **`ug configure`**, restrict MCP servers to safe tool subsets (`get_*` prefixes), isolate external provider keys in Unity Catalog secrets, and separate callers (`EXECUTE`) from platform admins (`CREATE SERVICE`, `MANAGE`).
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Coding agent quickstart (`ug` CLI)](https://docs.databricks.com/aws/en/ai-gateway/coding-agent-quickstart)
# MAGIC - [Govern an MCP service](https://docs.databricks.com/aws/en/ai-gateway/govern-mcp-service)

# COMMAND ----------

import fnmatch
import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Demonstrate MCP tool prefix allowlisting (safe read-only prefixes like get_* / list_*)
allowed_patterns = ["get_*", "list_*", "search_*"]
candidate_tools = ["get_customer", "list_orders", "search_docs", "delete_table", "drop_schema"]

rows = []
for tool in candidate_tools:
    allowed = any(fnmatch.fnmatch(tool, p) for p in allowed_patterns)
    rows.append((tool, "ALLOWED" if allowed else "DENIED: Tool not allowed by MCP service configuration"))

fq = f"`{CATALOG}`.`{SCHEMA}`.ug_mcp_tool_allowlist_audit"
spark.createDataFrame(rows, ["mcp_tool_name", "gateway_enforcement"]).write.format("delta").mode("overwrite").saveAsTable(fq)
display(spark.table(fq))
assert spark.table(fq).filter("gateway_enforcement = 'ALLOWED'").count() == 3
assert spark.table(fq).filter("gateway_enforcement LIKE 'DENIED%'").count() == 2
print("Verified MCP tool allowlisting & Unity Gateway governance matrix cleanly!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Developer Onboarding with `ug` CLI
# MAGIC ```bash
# MAGIC uv tool install unity-gateway
# MAGIC ug configure --agents claude,codex
# MAGIC ug mcp add --agents claude --names production.ai.support-tools
# MAGIC ug skills add --names production.ai.sql-review
# MAGIC ug claude
# MAGIC ug usage --all
# MAGIC ```
