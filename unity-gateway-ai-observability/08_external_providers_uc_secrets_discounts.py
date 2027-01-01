# Databricks notebook source
# DBTITLE 1,08 — Multi-Cloud LLM Hub: External Providers, UC Secrets & Price Multipliers
# MAGIC %md
# MAGIC # 08 · Multi-Cloud Enterprise LLM Hub: External Providers, UC Secret Credentials & Provider Price Multipliers
# MAGIC
# MAGIC **Use case:** One Unity Gateway endpoint fronts **OpenAI, Azure OpenAI, Anthropic, Amazon Bedrock & Bedrock Mantle, Microsoft Foundry, Google Gemini Enterprise and Custom HTTP** providers. Provider keys live in **Unity Catalog secrets** so they can be rotated without editing any endpoint, and negotiated enterprise discounts are modeled as **provider price multipliers** so finance can compare list price with contracted spend.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Unity Gateway concepts](https://docs.databricks.com/aws/en/unity-gateway/)
# MAGIC - [External models](https://docs.databricks.com/aws/en/generative-ai/external-models/)
# MAGIC - [Unity Catalog secrets](https://docs.databricks.com/aws/en/security/secrets/)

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
# MAGIC ### 1 · Provider registry: one gateway model per provider, credentials referenced by UC secret name
# MAGIC Each external provider is registered once. The endpoint stores only a **secret reference** (`uc_secret_key`), never a raw key. The `negotiated_multiplier` is the contracted discount applied to list price (`0.85` = 15% off).
# MAGIC
# MAGIC Auth modes and secret key names below are **modeled for this demo**. Confirm the exact auth-mode list in the External models docs before publishing externally.

# COMMAND ----------

PROVIDERS = [
    # provider, gateway_model, auth_mode, uc_secret_key, negotiated_multiplier
    ("OpenAI", "gpt-chat-enterprise", "API key header (Bearer) from UC secret", "openai_api_key", 0.88),
    ("Azure OpenAI", "gpt-chat-azure", "Entra ID service principal (OAuth client credentials)", "azure_openai_client_secret", 0.90),
    ("Anthropic", "claude-opus", "API key header (x-api-key) from UC secret", "anthropic_api_key", 0.82),
    ("Amazon Bedrock", "llama-3-70b", "AWS access key pair from UC secret", "bedrock_access_key", 0.86),
    ("Bedrock Mantle", "bedrock-mantle-chat", "AWS IAM role assumption", "bedrock_mantle_role_arn", 0.86),
    ("Microsoft Foundry", "foundry-chat", "Entra ID service principal (OAuth client credentials)", "foundry_client_secret", 0.91),
    ("Google Gemini Enterprise", "gemini-neon", "Google service account JSON from UC secret", "gemini_service_account_json", 0.84),
    ("Custom HTTP", "internal-kimi-proxy", "Custom header map (secret-backed) inside private network", "custom_http_header_map", 1.00),
]

# The 8 auth modes this demo documents. Names are modeled, verify against the External models docs.
AUTH_MODES = [
    ("API key header", "Provider key in a provider-specific header (x-api-key, api-key)", "OpenAI, Anthropic"),
    ("Bearer token", "Static bearer token in the Authorization header", "OpenAI-compatible endpoints"),
    ("Entra ID service principal", "OAuth client credentials, token refreshed by the gateway", "Azure OpenAI, Microsoft Foundry"),
    ("AWS access key pair", "Access key and secret stored as UC secrets", "Amazon Bedrock"),
    ("AWS IAM role", "Role assumption, no long-lived keys", "Bedrock Mantle"),
    ("Google service account", "Service account JSON stored as a UC secret", "Google Gemini Enterprise"),
    ("Custom header map", "Arbitrary secret-backed headers for custom HTTP", "Custom HTTP"),
    ("Private network, no credential", "Reachability controlled by network policy, no gateway credential", "Custom HTTP inside a VPC"),
]

# Which gateway route each trace model maps to (matches 01_ai_gateway_traces_generator.py routed_model values)
ROUTE_TO_PROVIDER = {
    "claude-opus": "Anthropic",
    "gemini-neon": "Google Gemini Enterprise",
    "llama-3-70b": "Amazon Bedrock",
}

display(spark.createDataFrame(AUTH_MODES, ["auth_mode", "how_it_works", "typical_providers"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 · Build the provider discount simulation over `gateway_otel_traces`
# MAGIC `est_cost_usd` in the traces is treated as **list price**. The negotiated multiplier converts it into contracted spend, and the difference is the savings the platform team can show finance.

# COMMAND ----------

provider_df = spark.createDataFrame(
    PROVIDERS,
    ["provider", "gateway_model", "auth_mode", "uc_secret_key", "negotiated_multiplier"],
)
route_df = spark.createDataFrame(list(ROUTE_TO_PROVIDER.items()), ["routed_model", "provider"])
traces = spark.table(f"`{CATALOG}`.`{SCHEMA}`.gateway_otel_traces")

savings = (
    traces.join(route_df, "routed_model")
    .join(provider_df, "provider")
    .groupBy("provider", "routed_model", "gateway_model", "auth_mode", "uc_secret_key", "negotiated_multiplier")
    .agg(
        F.count("trace_id").alias("requests"),
        F.sum("input_tokens").alias("input_tokens"),
        F.sum("output_tokens").alias("output_tokens"),
        F.round(F.sum("est_cost_usd"), 6).alias("list_cost_usd"),
    )
    .withColumn("discounted_cost_usd", F.round(F.col("list_cost_usd") * F.col("negotiated_multiplier"), 6))
    .withColumn("savings_usd", F.round(F.col("list_cost_usd") - F.col("discounted_cost_usd"), 6))
    .withColumn("savings_pct", F.round((1 - F.col("negotiated_multiplier")) * 100, 1))
    .withColumn("computed_at", F.current_timestamp())
)

fq = f"`{CATALOG}`.`{SCHEMA}`.provider_discount_savings"
savings.write.format("delta").mode("overwrite").saveAsTable(fq)
display(spark.table(fq).orderBy("provider"))

# COMMAND ----------

result = spark.table(fq)
totals = result.agg(
    F.round(F.sum("list_cost_usd"), 6).alias("list_total_usd"),
    F.round(F.sum("discounted_cost_usd"), 6).alias("discounted_total_usd"),
    F.round(F.sum("savings_usd"), 6).alias("savings_total_usd"),
).collect()[0]
print(f"List spend: ${totals['list_total_usd']} | Contracted spend: ${totals['discounted_total_usd']} | Savings: ${totals['savings_total_usd']}")
assert result.count() == len(ROUTE_TO_PROVIDER), "Expected one row per routed provider"
assert result.filter("savings_usd < 0").count() == 0, "Multipliers must never increase cost"

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 · Rotate a provider key without touching the endpoint
# MAGIC The endpoint references `uc_secret_key` by name. Rotation writes a new value to the same secret key, so the next request uses the new credential and the endpoint definition does not change.
# MAGIC ```bash
# MAGIC # Write the rotated key to the same secret key referenced by the endpoint
# MAGIC databricks secrets put-secret <scope> anthropic_api_key --profile <profile>
# MAGIC ```
# MAGIC Use the scope and profile from your own workspace. Never paste a live key into a notebook cell.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **One gateway, eight provider families:** OpenAI, Azure OpenAI, Anthropic, Bedrock, Bedrock Mantle, Microsoft Foundry, Gemini Enterprise and Custom HTTP share one governance layer.
# MAGIC - **Credentials stay in Unity Catalog secrets:** endpoints reference secret names, so rotation is a secret write, not an endpoint edit.
# MAGIC - **Price multipliers make discounts visible:** `provider_discount_savings` shows list spend, contracted spend and savings per provider route.
# MAGIC - **Pair with the budget notebooks:** feed `provider_discount_savings` into the chargeback view in `10_budgets_spend_controls_chargeback_tags.py`.
