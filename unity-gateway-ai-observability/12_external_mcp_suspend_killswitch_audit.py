# Databricks notebook source
# DBTITLE 1,12 — External MCP Servers, Suspend/Resume Kill-Switch & Audit Trail
# MAGIC %md
# MAGIC # 12 · Zero-Trust Agentic Tooling & Incident Kill-Switch: External & Managed MCP Servers + Suspend/Resume + `system.access.audit`
# MAGIC
# MAGIC **Use case:** Coding and support agents call external MCP servers (GitHub, Jira, Confluence, Slack, Google Drive, Glean) with per-user OAuth. When a tool misbehaves or an incident starts, SecOps must **stop one MCP service immediately**, then prove afterwards who called what, and whether a human or an agent made each call.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Govern an MCP service](https://docs.databricks.com/aws/en/ai-gateway/govern-mcp-service)
# MAGIC - [Audit log system table](https://docs.databricks.com/aws/en/admin/system-tables/audit-logs)
# MAGIC - [Unity Gateway concepts](https://docs.databricks.com/aws/en/unity-gateway/)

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
# MAGIC ### 1 · External & managed MCP servers: what each one needs
# MAGIC | MCP server type | Auth | Notes |
# MAGIC |---|---|---|
# MAGIC | Managed (Databricks-hosted, UC functions and Genie) | Workspace identity | Calls run as the caller or as a service principal |
# MAGIC | External (GitHub, Jira, Confluence, Slack, Google Drive, Glean) | Per-user OAuth through a UC connection | Each user authorizes once, and the token is scoped to that user |
# MAGIC | Elicitation (ASK) | Human confirmation | Paused tool calls wait for the user to approve in the client |

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 · Query `system.access.audit` for MCP and Unity Catalog events (graceful fallback)
# MAGIC The live query reads `mcpCall`, `suspendMcpService` and `resumeMcpService` events. If the audit system table is not readable from this workspace, the notebook falls back to a seeded simulation with the same columns, and labels the source.

# COMMAND ----------

AUDIT_SQL = """
SELECT
  CAST(event_time AS STRING)            AS event_time,
  action_name                           AS action_name,
  service_name                          AS service_name,
  user_identity.email                   AS user_email,
  identity_metadata.run_by              AS run_by,
  identity_metadata.run_as              AS run_as,
  CAST(request_params AS STRING)        AS request_params
FROM system.access.audit
WHERE event_date >= date_sub(current_date(), 30)
  AND service_name IN ('mcpService', 'unityCatalog')
  AND action_name IN ('mcpCall', 'suspendMcpService', 'resumeMcpService')
ORDER BY event_time DESC
LIMIT 500
"""

COLUMNS = ["event_time", "action_name", "service_name", "user_email", "run_by", "run_as", "request_params"]

SIMULATED = [
    ("2027-01-01 08:02:11", "mcpCall", "mcpService", "alice@example.com", "alice@example.com", None, "tool=get_customer"),
    ("2027-01-01 08:05:40", "mcpCall", "mcpService", "alice@example.com", "alice@example.com", "sp-support-agent", "tool=list_orders"),
    ("2027-01-01 08:09:03", "mcpCall", "mcpService", "bob@example.com", "bob@example.com", "sp-sql-copilot", "tool=search_docs"),
    ("2027-01-01 08:14:27", "mcpCall", "mcpService", "sp-support-agent", "alice@example.com", "sp-support-agent", "tool=delete_orders"),
    ("2027-01-01 08:16:50", "suspendMcpService", "unityCatalog", "secops@example.com", "secops@example.com", None, "service=custom.prod.github_mcp"),
    ("2027-01-01 08:18:02", "mcpCall", "mcpService", "sp-sql-copilot", "bob@example.com", "sp-sql-copilot", "tool=get_table_info"),
    ("2027-01-01 09:31:15", "resumeMcpService", "unityCatalog", "secops@example.com", "secops@example.com", None, "service=custom.prod.github_mcp"),
]

try:
    live_df = spark.sql(AUDIT_SQL)
    live_count = live_df.count()
    live_controls = live_df.filter(F.col("action_name").isin("suspendMcpService", "resumeMcpService")).count()
    if live_count > 0 and live_controls > 0:
        source = "system.access.audit (live)"
        audit_df = live_df.select(*COLUMNS)
        print(f"Read {live_count} MCP audit events ({live_controls} control actions) from system.access.audit")
    elif live_count > 0:
        source = "system.access.audit (live) + simulated kill-switch drill"
        drill_df = spark.createDataFrame([r for r in SIMULATED if r[1] in ("suspendMcpService", "resumeMcpService")], COLUMNS)
        audit_df = live_df.select(*COLUMNS).unionByName(drill_df)
        print(f"Read {live_count} live MCP audit events + appended 2 simulated kill-switch drill events")
    else:
        source = "simulated (no MCP audit events in last 30d)"
        audit_df = spark.createDataFrame(SIMULATED, COLUMNS)
        print("No live MCP audit events in last 30d; using seeded incident drill dataset")
except Exception as e:
    source = "simulated (system.access.audit not readable here)"
    print(f"system.access.audit unavailable: {str(e).splitlines()[0][:200]}")
    audit_df = spark.createDataFrame(SIMULATED, COLUMNS)

display(audit_df.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 · Separate human callers from agent callers
# MAGIC The rule: when `run_as` is a different identity than `run_by`, the call was made by an **agent** (a service principal) acting for a **human** (`run_by`). When they match, or `run_as` is empty, the call is **human**. Kill-switch reviews need this split, because revoking a human does not stop an agent, and suspending the MCP service stops both.

# COMMAND ----------

classified = (
    audit_df.withColumn(
        "caller_type",
        F.when(
            F.col("run_as").isNotNull() & (F.col("run_as") != F.col("run_by")),
            F.lit("AGENT"),
        ).otherwise(F.lit("HUMAN")),
    )
    .withColumn("is_control_action", F.col("action_name").isin("suspendMcpService", "resumeMcpService"))
    .withColumn("source", F.lit(source))
    .withColumn("tool", F.regexp_extract("request_params", r"tool=([A-Za-z0-9_\-\.]+)", 1))
    .withColumn("is_destructive_tool", F.col("tool").rlike("^(delete|drop|truncate)_"))
)

fq = f"`{CATALOG}`.`{SCHEMA}`.mcp_killswitch_audit"
classified.write.format("delta").mode("overwrite").saveAsTable(fq)
display(spark.table(fq).orderBy("event_time"))

# COMMAND ----------

summary = (
    spark.table(fq)
    .groupBy("caller_type", "action_name")
    .agg(F.count("*").alias("events"), F.sum(F.when(F.col("is_destructive_tool"), 1).otherwise(0)).alias("destructive_tool_calls"))
    .orderBy("caller_type", "action_name")
)
display(summary)

assert spark.table(fq).count() > 0, "Audit table is empty"
assert spark.table(fq).filter("is_control_action").count() >= 1, "Expected at least one suspend or resume event"

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4 · Kill-switch: suspend and resume one MCP service
# MAGIC Suspend stops every caller of that MCP service at once. Resume restores it. The commands below are **not executed** by this notebook, because they change production access. Run them only in an incident runbook.
# MAGIC
# MAGIC ```python
# MAGIC from databricks.sdk import WorkspaceClient
# MAGIC
# MAGIC w = WorkspaceClient()
# MAGIC FULL_NAME = "custom.prod.github_mcp"  # catalog.schema.name of the MCP service
# MAGIC
# MAGIC # Suspend: PATCH /api/2.1/unity-catalog/mcp-services/<c>.<s>.<n>?update_mask=suspended
# MAGIC w.api_client.do(
# MAGIC     "PATCH",
# MAGIC     f"/api/2.1/unity-catalog/mcp-services/{FULL_NAME}",
# MAGIC     query={"update_mask": "suspended"},
# MAGIC     body={"suspended": True},
# MAGIC )
# MAGIC
# MAGIC # Resume: same endpoint, suspended set back to False
# MAGIC w.api_client.do(
# MAGIC     "PATCH",
# MAGIC     f"/api/2.1/unity-catalog/mcp-services/{FULL_NAME}",
# MAGIC     query={"update_mask": "suspended"},
# MAGIC     body={"suspended": False},
# MAGIC )
# MAGIC ```
# MAGIC The request body shape is an assumption to confirm against the MCP services API reference before you use it in an incident.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5 · Calling an MCP server from code with `DatabricksMCPClient`
# MAGIC ```python
# MAGIC from databricks_mcp import DatabricksMCPClient
# MAGIC from databricks.sdk import WorkspaceClient
# MAGIC
# MAGIC client = DatabricksMCPClient(
# MAGIC     server_url="<your Unity Gateway MCP service URL>",
# MAGIC     workspace_client=WorkspaceClient(),
# MAGIC )
# MAGIC tools = client.list_tools()           # only tools allowed by the service configuration
# MAGIC result = client.call_tool("get_customer", {"customer_id": "C-1042"})
# MAGIC ```
# MAGIC Tool allowlists (for example `get_*`, `list_*`, `search_*`) are enforced by the service, so a denied tool never reaches the external server. Check the `DatabricksMCPClient` reference for the exact import path in your SDK version.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Suspend is the fastest control:** one PATCH stops every caller of an MCP service, human or agent.
# MAGIC - **Audit separates the callers:** `run_by` is the human, `run_as` is the identity that acted, and `caller_type` shows which is which.
# MAGIC - **Per-user OAuth scopes the blast radius:** each external tool only reaches the data its user authorized.
# MAGIC - **Destructive tools are visible:** delete, drop and truncate calls are flagged for review.
# MAGIC - **Output is evidence:** `mcp_killswitch_audit` records the trail for the incident report.
