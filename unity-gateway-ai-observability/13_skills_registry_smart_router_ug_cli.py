# Databricks notebook source
# DBTITLE 1,13 — Skills Registry & Smart Router: Coding Agent Fleet at Lower Cost
# MAGIC %md
# MAGIC # 13 · Enterprise Coding Agent Fleet at Half the Cost: Skills Registry + Smart Router (`ug` CLI)
# MAGIC
# MAGIC **Use case:** A platform team runs Claude Code and Codex across hundreds of engineers. A **skills registry** gives every agent the same vetted playbooks. **Smart Router** keeps the lead agent on a frontier model and delegates subagent work to faster, cheaper models. This notebook estimates the token-cost savings from that split and records them.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Coding agent quickstart (`ug` CLI)](https://docs.databricks.com/aws/en/ai-gateway/coding-agent-quickstart)
# MAGIC - [Unity Gateway concepts](https://docs.databricks.com/aws/en/unity-gateway/)
# MAGIC - [AI Gateway usage tracking](https://docs.databricks.com/aws/en/ai-gateway/usage-tracking)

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
# MAGIC ### 1 · Assumptions for the simulation
# MAGIC These are modeling inputs, not measured values. Change them to match your own traffic and price sheet.
# MAGIC - **Lead model:** the traced `routed_model` (lead agent, frontier model).
# MAGIC - **Delegated share:** the share of tokens a lead agent hands to subagents.
# MAGIC - **Subagent price ratio:** the subagent model's per-token cost relative to the lead model.

# COMMAND ----------

LEAD_MODEL = "claude-opus"
SUBAGENT_MODEL = "llama-3-70b"
SUBAGENT_TOKEN_SHARE = 0.40   # 40% of tokens delegated to subagents
SUBAGENT_PRICE_RATIO = 0.20   # subagent costs 20% per token of the lead model

assumptions = spark.createDataFrame(
    [(LEAD_MODEL, SUBAGENT_MODEL, SUBAGENT_TOKEN_SHARE, SUBAGENT_PRICE_RATIO)],
    ["lead_model", "subagent_model", "subagent_token_share", "subagent_price_ratio"],
)
display(assumptions)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 · Lead-only cost vs Smart Router cost over `gateway_otel_traces`
# MAGIC Lead-only cost is what the fleet pays when every token goes to the lead model. Smart Router cost blends the lead share and the cheaper subagent share.

# COMMAND ----------

traces = spark.table(f"`{CATALOG}`.`{SCHEMA}`.gateway_otel_traces").filter(F.col("routed_model") == LEAD_MODEL)

smart = (
    traces.groupBy("agent_app")
    .agg(
        F.count("trace_id").alias("lead_requests"),
        F.sum("input_tokens").alias("input_tokens"),
        F.sum("output_tokens").alias("output_tokens"),
        F.round(F.sum("est_cost_usd"), 6).alias("lead_only_cost_usd"),
    )
    .withColumn("delegated_tokens", F.round((F.col("input_tokens") + F.col("output_tokens")) * SUBAGENT_TOKEN_SHARE, 0).cast("long"))
    .withColumn(
        "smart_router_cost_usd",
        F.round(
            F.col("lead_only_cost_usd") * (1 - SUBAGENT_TOKEN_SHARE)
            + F.col("lead_only_cost_usd") * SUBAGENT_TOKEN_SHARE * SUBAGENT_PRICE_RATIO,
            6,
        ),
    )
    .withColumn("savings_usd", F.round(F.col("lead_only_cost_usd") - F.col("smart_router_cost_usd"), 6))
    .withColumn("savings_pct", F.round(F.col("savings_usd") / F.col("lead_only_cost_usd") * 100, 1))
    .withColumn("lead_model", F.lit(LEAD_MODEL))
    .withColumn("subagent_model", F.lit(SUBAGENT_MODEL))
    .withColumn("computed_at", F.current_timestamp())
)

fq = f"`{CATALOG}`.`{SCHEMA}`.smart_router_savings"
smart.write.format("delta").mode("overwrite").saveAsTable(fq)
display(spark.table(fq).orderBy("agent_app"))

# COMMAND ----------

result = spark.table(fq)
totals = result.agg(
    F.round(F.sum("lead_only_cost_usd"), 6).alias("lead_only"),
    F.round(F.sum("smart_router_cost_usd"), 6).alias("smart_router"),
    F.round(F.sum("savings_usd"), 6).alias("savings"),
).collect()[0]
print(f"Lead-only: ${totals['lead_only']} | Smart Router: ${totals['smart_router']} | Savings: ${totals['savings']}")
assert result.count() > 0, "No lead-model traces found to simulate"
assert result.filter("smart_router_cost_usd > lead_only_cost_usd").count() == 0, "Smart Router must not cost more than lead-only"

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 · Install, configure and enable (`ug` CLI)
# MAGIC The commands below are the onboarding path for a developer machine. They are **not executed** by this notebook, because they change a laptop and not the workspace.
# MAGIC ```bash
# MAGIC uv tool install unity-gateway
# MAGIC ug configure --agents claude,codex
# MAGIC ug claude --enable-smart-routing
# MAGIC ug codex --enable-smart-routing
# MAGIC ug cowork-smart-routing on
# MAGIC ```
# MAGIC Inside a session, `/smart-router usage` shows how many subagent calls were delegated and what they cost, and `/smart-router logs` shows the routing decisions.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4 · Skills registry: publish once, share with every agent
# MAGIC Skills live in a Unity Catalog schema, so access follows UC permissions.
# MAGIC ```bash
# MAGIC ug skills add --names production.ai.sql-review      # add a skill from the registry to your agents
# MAGIC ```
# MAGIC Browse the registry for one schema with `/ai-gateway/skills/?schema=<catalog>.<schema>`. Publishing from GitHub uses a GitHub Action that pushes the skill into the registry on merge. The schema name used here is the demo schema, so the skills endpoint for it is `/ai-gateway/skills/?schema=` followed by `{CATALOG}.{SCHEMA}`.

# COMMAND ----------

print(f"Skills registry path for this demo: /ai-gateway/skills/?schema={CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Shared skills, governed by UC:** one registry gives every coding agent the same vetted playbooks, and access follows schema permissions.
# MAGIC - **Keep the lead smart, delegate the rest:** Smart Router sends subagent work to cheaper models, so the frontier model is used where it matters.
# MAGIC - **Savings are measured, not guessed:** `smart_router_savings` shows lead-only cost against routed cost per agent app.
# MAGIC - **Assumptions are explicit:** the delegated share and price ratio are inputs, so finance can test their own numbers.
# MAGIC - **One onboarding path:** `uv tool install unity-gateway` and `ug configure` set up Claude Code and Codex together.
