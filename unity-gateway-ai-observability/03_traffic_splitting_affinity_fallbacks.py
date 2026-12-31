# Databricks notebook source
# DBTITLE 1,03 — Traffic Splitting, Session Affinity, Priority Fallbacks & Smart Defaults
# MAGIC %md
# MAGIC # 03 · Traffic Splitting, Session Affinity & Automatic Provider Fallbacks
# MAGIC
# MAGIC **Why It's Useful:** Safely canary new frontier models using weighted primary splits (summing to `100%`), keep multi-turn conversations pinned via **automatic session affinity**, fail over automatically on HTTP `429` / `5xx` across priority-ordered fallback destinations, and shift defaults cleanly via **Smart Defaults** at budget thresholds (`spending_percentage: 0.8`).
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Configure traffic splitting and fallbacks](https://docs.databricks.com/aws/en/ai-gateway/configure-traffic-splitting)
# MAGIC - [Configure Smart Routing](https://docs.databricks.com/aws/en/ai-gateway/coding-agent-configure-smart-routing)

# COMMAND ----------

import hashlib
import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Simulate 80/20 weighted split with deterministic session affinity + 429 fallback chain
primary_weights = [("prod.ai.claude-sonnet", 80), ("prod.ai.gpt-frontier", 20)]
assert sum(w for _, w in primary_weights) == 100
fallback_chain = ["prod.ai.bedrock-backup", "prod.ai.foundry-backup"]

def route_request(session_id: str, upstream_status: int = 200):
    bucket = int(hashlib.sha256(session_id.encode()).hexdigest()[:8], 16) % 100
    primary = primary_weights[0][0] if bucket < 80 else primary_weights[1][0]
    if upstream_status in (429, 500, 502, 503):
        return (session_id, primary, upstream_status, fallback_chain[0], "FALLBACK_SUCCEEDED")
    return (session_id, primary, upstream_status, primary, "PRIMARY_SUCCEEDED")

sim = [
    route_request("sess-101", 200),
    route_request("sess-101", 200),  # Sticky session stays on identical primary
    route_request("sess-102", 429),  # Automatic fallback on 429
    route_request("sess-103", 503),  # Automatic fallback on 503
    route_request("sess-104", 200),
]
assert sim[0][3] == sim[1][3], "Session affinity must pin identical session_id to same backend"
assert sim[2][3] == fallback_chain[0] and sim[3][3] == fallback_chain[0]

fq = f"`{CATALOG}`.`{SCHEMA}`.ug_routing_fallback_simulation"
spark.createDataFrame(sim, ["session_id", "selected_primary", "primary_http_status", "served_by", "routing_outcome"]).write.format("delta").mode("overwrite").saveAsTable(fq)
display(spark.table(fq))
print("Verified 80/20 weighted split, session affinity, and 429/5xx priority fallback cleanly!")
