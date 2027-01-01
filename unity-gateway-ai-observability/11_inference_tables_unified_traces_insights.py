# Databricks notebook source
# DBTITLE 1,11 — Inference Tables, Unified Traces & AI Gateway Insights
# MAGIC %md
# MAGIC # 11 · Full-Stack AI Quality & Agent Observability: Payload Logging (Inference Tables) + Unified Traces & Gateway Insights
# MAGIC
# MAGIC **Use case:** An SRE team needs to answer two questions. Is the experience fast enough (time to first byte at the tail)? And where is the money and time going (premium models on trivial prompts, MCP tool errors)? Payload logging writes every request and response to an **auto-created inference table**. Unified traces cover models, coding agents and Genie agents in one place, and AI Gateway Insights reports waste over 1, 7 and 30 days.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Inference tables for monitoring and debugging](https://docs.databricks.com/aws/en/machine-learning/model-serving/inference-tables)
# MAGIC - [AI Gateway usage tracking](https://docs.databricks.com/aws/en/ai-gateway/usage-tracking)
# MAGIC - [Unity Gateway concepts](https://docs.databricks.com/aws/en/unity-gateway/)

# COMMAND ----------

import random
import re
from datetime import datetime, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, MapType, StringType, StructField, StructType, TimestampType,
)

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
# MAGIC ### 1 · Inference table mirror: `demo_gateway_inference_logs`
# MAGIC Auto-created inference tables carry one row per request. This notebook builds a **schema mirror** with the same core fields (`request_id`, `invocation_id`, `request_tags`, `time_to_first_byte_ms`, `latency_ms`, `destination_model`, `request`, `response`, `sampling_fraction`) so the analysis below runs anywhere, even where payload logging is off. The data is synthetic and seeded for repeatable results.

# COMMAND ----------

LOG_SCHEMA = StructType([
    StructField("request_id", StringType()),
    StructField("invocation_id", StringType()),
    StructField("request_time", TimestampType()),
    StructField("endpoint_name", StringType()),
    StructField("destination_model", StringType()),
    StructField("request_tags", MapType(StringType(), StringType())),
    StructField("sampling_fraction", DoubleType()),
    StructField("time_to_first_byte_ms", LongType()),
    StructField("latency_ms", LongType()),
    StructField("status_code", IntegerType()),
    StructField("request", StringType()),
    StructField("response", StringType()),
])

rng = random.Random(42)
START = datetime(2026, 12, 1, 9, 0, 0)
AGENT_APPS = ["devrel-video-agent", "support-rag-bot", "sql-copilot", "genie-analyst"]
SHORT_PROMPTS = ["Status of order 1042?", "Thanks, that works.", "Repeat the last line.", "Yes"]
LONG_PROMPT = "Summarize the account health for the top 20 EMEA accounts, include renewal risk, open support tickets and recent product usage trends, and draft next steps for each owner. "

rows = []
for i in range(1, 301):
    agent = rng.choice(AGENT_APPS)
    if agent == "sql-copilot":
        model = rng.choices(["claude-opus", "llama-3-70b", "gemini-neon"], weights=[0.5, 0.3, 0.2])[0]
    else:
        model = rng.choices(["claude-opus", "llama-3-70b", "gemini-neon"], weights=[0.3, 0.4, 0.3])[0]
    short = rng.random() < 0.35
    prompt = rng.choice(SHORT_PROMPTS) if short else LONG_PROMPT * rng.randint(1, 3)
    mcp_error = agent in ("support-rag-bot", "genie-analyst") and rng.random() < 0.12
    response = '{"error":"mcp_tool_timeout","tool":"get_orders"}' if mcp_error else "Here is the summary you asked for."
    base_ttfb = {"claude-opus": 420, "llama-3-70b": 180, "gemini-neon": 260}[model]
    ttfb = int(max(40, rng.gauss(base_ttfb, base_ttfb * 0.35) + (900 if rng.random() < 0.04 else 0)))
    latency = ttfb + rng.randint(300, 2400)
    rows.append((
        f"req-{i:05d}",
        f"inv-{rng.randint(1000, 9999)}",
        START + timedelta(hours=rng.randint(0, 30 * 24)),
        f"ug-{agent}-endpoint",
        model,
        {"agent_app": agent, "env": "prod", "cost_center": {"devrel-video-agent": "CC-DEVREL-100", "support-rag-bot": "CC-SUPPORT-200", "sql-copilot": "CC-DATA-300", "genie-analyst": "CC-DATA-310"}[agent]},
        0.25,
        ttfb,
        latency,
        504 if mcp_error else 200,
        prompt,
        response,
    ))

fq = f"`{CATALOG}`.`{SCHEMA}`.demo_gateway_inference_logs"
spark.createDataFrame(rows, LOG_SCHEMA).write.format("delta").mode("overwrite").saveAsTable(fq)
logs = spark.table(fq)
print(f"Wrote {logs.count()} inference-log rows to {fq}")
display(logs.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 · Time to first byte at the tail, per destination model
# MAGIC TTFB is the number users feel first. The p95 below is the value to alert on.

# COMMAND ----------

ttfb_by_model = (
    logs.groupBy("destination_model")
    .agg(
        F.count("request_id").alias("requests"),
        F.round(F.avg("time_to_first_byte_ms"), 1).alias("ttfb_avg_ms"),
        F.round(F.percentile_approx("time_to_first_byte_ms", 0.5), 1).alias("ttfb_p50_ms"),
        F.round(F.percentile_approx("time_to_first_byte_ms", 0.95), 1).alias("ttfb_p95_ms"),
        F.round(F.percentile_approx("latency_ms", 0.95), 1).alias("latency_p95_ms"),
    )
    .orderBy("ttfb_p95_ms", ascending=False)
)
display(ttfb_by_model)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 · Waste patterns over 1, 7 and 30 days
# MAGIC Two waste patterns are measured, with the window anchored to the newest log row:
# MAGIC - **Inefficient Model Usage:** a premium model (`claude-opus`) receives a short prompt (under 60 characters) that a cheaper route could serve.
# MAGIC - **MCP Errors & Waste:** tool calls that returned `mcp_tool_timeout`. Their request tokens are counted as wasted.

# COMMAND ----------

latest = logs.agg(F.max("request_time").alias("t")).collect()[0]["t"]
PREMIUM_MODEL = "claude-opus"
SHORT_CHARS = 60

waste_rows = []
for days in (1, 7, 30):
    window = logs.filter(F.col("request_time") >= F.expr(f"timestamp'{latest}' - INTERVAL {days} DAYS"))
    total = window.count()
    inefficient = window.filter((F.col("destination_model") == PREMIUM_MODEL) & (F.length("request") < SHORT_CHARS))
    mcp_waste = window.filter(F.col("response").contains("mcp_tool_timeout"))
    waste_rows.append((
        f"last {days} day(s)",
        int(total),
        int(inefficient.count()),
        float(round(inefficient.count() / max(total, 1) * 100, 1)),
        int(mcp_waste.count()),
        int(round(float(mcp_waste.agg(F.sum(F.length("request") / 4)).collect()[0][0] or 0.0))),
    ))

display(spark.createDataFrame(
    waste_rows,
    ["window", "total_requests", "inefficient_premium_requests", "inefficient_pct", "mcp_error_calls", "approx_wasted_request_tokens"],
))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4 · Unified trace view across models, coding agents and Genie agents
# MAGIC The unified trace table lets one query follow a request from a model call to a coding agent to a Genie agent. The example below groups the synthetic traces by `agent_app` and shows the routed model mix, using the `gateway_otel_traces` table from notebook 01.

# COMMAND ----------

unified = (
    spark.table(f"`{CATALOG}`.`{SCHEMA}`.gateway_otel_traces")
    .groupBy("agent_app", "routed_model")
    .agg(
        F.count("trace_id").alias("traces"),
        F.round(F.avg("latency_ms"), 1).alias("avg_latency_ms"),
        F.sum(F.when(F.col("guardrail_status") != "PASSED", 1).otherwise(0)).alias("guardrail_blocks"),
    )
    .orderBy("agent_app", "routed_model")
)
display(unified)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5 · Ask Genie the follow-up questions
# MAGIC Insights answers are easiest to act on as follow-up questions in a Genie space built on `demo_gateway_inference_logs`:
# MAGIC - Which agents sent short prompts to `claude-opus` in the last 7 days?
# MAGIC - What is the p95 time to first byte by destination model this week compared with last week?
# MAGIC - Which MCP tool produced the most `mcp_tool_timeout` responses in the last 30 days?

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Payload logging is the evidence layer:** inference tables capture request, response, TTFB and sampling per call, so incidents can be replayed.
# MAGIC - **Watch the tail, not the average:** TTFB p95 shows what the slowest users feel.
# MAGIC - **Waste is measurable:** premium-model misuse and MCP timeouts are counted over 1, 7 and 30 days.
# MAGIC - **One trace view across agent types:** models, coding agents and Genie agents share one schema for joins.
# MAGIC - **Act through Genie:** the follow-up questions turn the tables into a conversation for the team.
