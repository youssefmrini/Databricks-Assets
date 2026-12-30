# Databricks notebook source
# DBTITLE 1,01 — Synthetic Unity Gateway LLM Usage & Unified OTEL Traces Generator
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Unity Gateway Usage & Unified OpenTelemetry Traces (`youssef_demo.unity_gateway_ai_observability`)
# MAGIC Populates realistic multi-model LLM gateway traces (`claude`, `gemini`, `llama`) with token counts, latency, PII guardrail verdicts, and smart-router selections.

# COMMAND ----------

import re
from datetime import datetime, timedelta, timezone
from pyspark.sql import Row

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_gateway_ai_observability", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
base = datetime(2026, 12, 29, 9, 0, 0, tzinfo=timezone.utc)
rows = [
    Row(f"trace-{i:04d}", ["devrel-video-agent", "support-rag-bot", "sql-copilot"][i % 3],
        ["claude-opus", "gemini-neon", "llama-3-70b"][i % 3],
        int(600 + (i * 85) % 2400), int(180 + (i * 37) % 800),
        int(280 + (i * 41) % 1200),
        "BLOCKED_PII" if i % 13 == 0 else "PASSED",
        float(round(0.004 + (i % 5) * 0.006, 4)),
        base + timedelta(minutes=i * 4))
    for i in range(1, 41)
]
spark.createDataFrame(rows, ["trace_id", "agent_app", "routed_model", "input_tokens", "output_tokens", "latency_ms", "guardrail_status", "est_cost_usd", "trace_ts"]).write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.gateway_otel_traces")
print(f"Populated 40 synthetic Unity Gateway OTEL trace rows in `{CATALOG}`.`{SCHEMA}`.gateway_otel_traces")
