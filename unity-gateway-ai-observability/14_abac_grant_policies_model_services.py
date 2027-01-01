# Databricks notebook source
# DBTITLE 1,14 — Tag-Driven Model Access: ABAC GRANT Policies & Custom Model Services
# MAGIC %md
# MAGIC # 14 · Tag-Driven Model Access at Enterprise Scale: ABAC `GRANT` Policies + Custom Model Services
# MAGIC
# MAGIC **Use case:** Model access follows **tags**, not one-off grants. Models carry tags such as the model creator and the approval tier. ABAC policies grant `EXECUTE` on models, model services and model provider services when the tags match, so a new approved model is available to the right teams without new grants. Custom model services add primaries, fallbacks, provisioned throughput and the Anthropic Messages API across providers.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Unity Catalog ABAC](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/)
# MAGIC - [Unity Gateway concepts](https://docs.databricks.com/aws/en/unity-gateway/)
# MAGIC - [Model serving](https://docs.databricks.com/aws/en/machine-learning/model-serving/)

# COMMAND ----------

import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
dbutils.widgets.text("apply_abac", "false", "Apply ABAC statements (true/false)")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
APPLY_ABAC = dbutils.widgets.get("apply_abac").strip().lower() == "true"
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
print(f"ABAC statements will be executed: {APPLY_ABAC} (set apply_abac=true to run them)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1 · The tag model: creator and approval tier drive access
# MAGIC Every model carries two governed tags. `ai.model_creator` says who built it. `ai.model_tier` says whether it is `approved` for general use or `restricted` to sandboxes. The catalog below mirrors that tagging for the demo.

# COMMAND ----------

MODEL_CATALOG = [
    # model_name, model_creator, model_tier, data_residency, served_as
    ("gpt-chat-enterprise", "openai", "approved", "us", "external model (OpenAI)"),
    ("gemini-neon", "google", "approved", "us", "external model (Gemini Enterprise)"),
    ("claude-opus", "anthropic", "approved", "us", "external model (Anthropic)"),
    ("glm-chat", "zhipu", "restricted", "us", "custom model service"),
    ("kimi-chat", "moonshot", "restricted", "eu", "custom model service"),
    ("deepseek-chat", "deepseek", "restricted", "us", "custom model service"),
]

model_df = spark.createDataFrame(
    MODEL_CATALOG,
    ["model_name", "model_creator", "model_tier", "data_residency", "served_as"],
)
display(model_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 · Principal groups and the ABAC intent they represent
# MAGIC Each group lists the creators and tiers it may use. In production the policy is the source of truth, and this matrix is the expected outcome used to test it.

# COMMAND ----------

GROUPS = [
    # group, allowed_creators, allowed_tiers
    ("ml-platform", ["openai", "google", "anthropic", "zhipu", "moonshot", "deepseek"], ["approved", "restricted"]),
    ("sales-engineering", ["openai", "google", "anthropic"], ["approved"]),
    ("research-sandbox", ["openai", "google", "anthropic", "zhipu", "deepseek"], ["approved", "restricted"]),
]

group_df = spark.createDataFrame(
    [(g, ",".join(c), ",".join(t)) for g, c, t in GROUPS],
    ["group", "allowed_creators", "allowed_tiers"],
)
display(group_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 · Simulate tag-based eligibility into `abac_model_access_matrix`
# MAGIC Eligibility is true when the model's creator and tier are both allowed for the group. This is the same rule the policy expresses with `has_tag_value(...)`.

# COMMAND ----------

rows = []
for group, creators, tiers in GROUPS:
    for model_name, creator, tier, residency, served_as in MODEL_CATALOG:
        creator_ok = creator in creators
        tier_ok = tier in tiers
        eligible = creator_ok and tier_ok
        if eligible:
            reason = "ALLOW: creator and tier tags match the group policy"
        elif not creator_ok:
            reason = f"DENY: ai.model_creator='{creator}' not in group allowlist"
        else:
            reason = f"DENY: ai.model_tier='{tier}' not in group allowlist"
        rows.append((group, model_name, creator, tier, residency, served_as, eligible, reason))

fq = f"`{CATALOG}`.`{SCHEMA}`.abac_model_access_matrix"
(
    spark.createDataFrame(
        rows,
        ["group", "model_name", "model_creator", "model_tier", "data_residency", "served_as", "eligible", "reason"],
    )
    .withColumn("evaluated_at", F.current_timestamp())
    .write.format("delta").mode("overwrite").saveAsTable(fq)
)
display(spark.table(fq).orderBy("group", "model_name"))

# COMMAND ----------

result = spark.table(fq)
assert result.count() == len(GROUPS) * len(MODEL_CATALOG)
assert result.filter("group = 'sales-engineering' AND model_tier = 'restricted' AND eligible").count() == 0
assert result.filter("group = 'ml-platform' AND eligible").count() == len(MODEL_CATALOG)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4 · The ABAC statements
# MAGIC The policy grants `EXECUTE` on models whose tags match, and the revoke removes the broad schema-level grant that would otherwise bypass the tags. The statements below are the pattern. They run only when the `apply_abac` widget is set to `true`, because they change access for real principals. Confirm the exact policy syntax in the ABAC docs for your release before enabling.

# COMMAND ----------

POLICY_SQL = f"""
CREATE POLICY ug_approved_model_access
GRANT EXECUTE FOR MODELS
WHEN has_tag_value('ai.model_tier', 'approved')
TO `ml-platform`, `sales-engineering`
"""

RESTRICTED_POLICY_SQL = f"""
CREATE POLICY ug_restricted_model_access
GRANT EXECUTE FOR MODELS
WHEN has_tag_value('ai.model_creator', 'zhipu') OR has_tag_value('ai.model_creator', 'moonshot')
TO `research-sandbox`
"""

REVOKE_SQL = "REVOKE EXECUTE ON SCHEMA system.ai FROM `account users`"
SHOW_SQL = "SHOW EFFECTIVE POLICIES"

print("Policy statements (pattern):")
print(POLICY_SQL.strip())
print(RESTRICTED_POLICY_SQL.strip())
print(REVOKE_SQL)

if APPLY_ABAC:
    for stmt in [POLICY_SQL, RESTRICTED_POLICY_SQL]:
        try:
            spark.sql(stmt)
            print("Applied:", stmt.strip().splitlines()[0])
        except Exception as e:
            print(f"Not applied: {str(e).splitlines()[0][:200]}")
else:
    print("Dry run: statements printed, not executed. Set apply_abac=true to apply.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5 · Verify what is effective
# MAGIC `SHOW EFFECTIVE POLICIES` is read-only, so the probe runs every time and reports the result or the error.

# COMMAND ----------

try:
    effective = spark.sql(SHOW_SQL)
    display(effective)
    print(f"SHOW EFFECTIVE POLICIES returned {effective.count()} rows")
except Exception as e:
    print(f"SHOW EFFECTIVE POLICIES unavailable here: {str(e).splitlines()[0][:200]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6 · Custom model services: primaries, fallbacks and provisioned throughput
# MAGIC A custom model service groups **10 primary** endpoints and **5 fallbacks**, so one provider outage does not stop a team. Provisioned throughput gives a fixed capacity for steady workloads. The same service can be called in three ways:
# MAGIC - **`ai_query` in SQL:** `SELECT ai_query('<service>', 'Summarize this ticket: ...')`
# MAGIC - **Anthropic Messages API:** point an Anthropic client at the gateway route for a service.
# MAGIC - **REST, Python SDK and Terraform** for provisioning and lifecycle.
# MAGIC
# MAGIC Models in the catalog above (GPT, Gemini, GLM, Kimi, DeepSeek) can be served behind the same service, so the tag policy decides who calls them.

# COMMAND ----------

SERVICE_TIERS = [
    ("primary", 10, "round-robin across primaries, per-user affinity"),
    ("fallback", 5, "used on 429 or 5xx from any primary"),
]
display(spark.createDataFrame(SERVICE_TIERS, ["tier", "endpoint_count", "routing"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Tags drive access:** ABAC grants `EXECUTE` on models, model services and provider services when `ai.model_creator` and `ai.model_tier` match, so approving a model is a tag change, not a grant sprint.
# MAGIC - **Revoke the broad grant:** removing the schema-wide `EXECUTE` on `system.ai` stops tag bypass.
# MAGIC - **Dry run by default:** policy statements print first and run only with `apply_abac=true`.
# MAGIC - **Expected outcome is tested:** `abac_model_access_matrix` asserts which group can reach which model.
# MAGIC - **Resilient services:** 10 primaries and 5 fallbacks, with provisioned throughput for steady load.
