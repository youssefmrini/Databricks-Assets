# Databricks notebook source
# DBTITLE 1,02 — Unity Gateway Architecture: Unified OpenAI, Anthropic, MCP & Skills Endpoints
# MAGIC %md
# MAGIC # 02 · Unity Gateway Architecture & Unified Endpoints
# MAGIC
# MAGIC **Why It's Useful:** Point standard OpenAI and Anthropic SDKs at a single Databricks workspace base URL (`/ai-gateway/...`) to govern Databricks-hosted models, external providers (OpenAI, Anthropic, Amazon Bedrock, Azure Foundry), MCP tool servers, and reusable agent Skills as **Unity Catalog objects (`catalog.schema.name`)**.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Unity Gateway Overview](https://docs.databricks.com/aws/en/unity-gateway/)
# MAGIC - [Unity Gateway Concepts](https://docs.databricks.com/aws/en/unity-gateway/concepts)
# MAGIC - [Unity Gateway Quickstart](https://docs.databricks.com/aws/en/unity-gateway/quickstart)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

routes = [
    ("OpenAI Chat Completions", "/ai-gateway/mlflow/v1/chat/completions", "Model Service", "OpenAI SDK / curl"),
    ("OpenAI Responses API", "/ai-gateway/mlflow/v1/responses", "Model Service", "OpenAI SDK (system.ai.gpt-5-2)"),
    ("Anthropic Messages API", "/ai-gateway/anthropic/v1/messages", "Model Provider Service", "Header: Databricks-Model-Provider-Service"),
    ("Codex Responses Route", "/ai-gateway/codex/v1", "Coding Agent", "wire_api = 'responses'"),
    ("MCP Tool Server", "/ai-gateway/mcp-services/<cat>.<sch>.<svc>", "MCP Service", "JSON-RPC tools/list & tools/call"),
    ("Skills Registry", "/ai-gateway/skills/", "UC Skill Object", "ug skills add <cat>.<sch>.<skill>"),
]
fq = f"`{CATALOG}`.`{SCHEMA}`.ug_unified_endpoints_catalog"
spark.createDataFrame(routes, ["protocol", "workspace_path", "uc_object_type", "client_pattern"]).write.format("delta").mode("overwrite").saveAsTable(fq)
display(spark.table(fq))
assert spark.table(fq).count() == 6
print("Verified Unity Gateway unified endpoint catalog cleanly!")
