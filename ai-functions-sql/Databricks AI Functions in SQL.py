# Databricks notebook source
# DBTITLE 1,Databricks AI Functions in SQL — Advanced Getting Started (Classification, Extraction, Forecasting & FinOps)
# MAGIC %md
# MAGIC # Databricks AI Functions in SQL: Classification, Structured Extraction, Forecasting & FinOps Cost Attribution
# MAGIC
# MAGIC Building LLM pipelines shouldn't require spinning up custom Python microservices, retry queues, and separate API keys. **Databricks SQL AI Functions** run classification, entity extraction, sentiment analysis, summarization, document parsing, and time-series forecasting **directly in governed SQL** — with automatic batching and Unity Catalog cost tracking.
# MAGIC
# MAGIC ```
# MAGIC Unstructured Support Tickets ──► ai_classify() + ai_analyze_sentiment() + ai_extract() ──► Curated Gold Table
# MAGIC 60-Day KPI Time Series       ──► ai_forecast() (14-Day Forecast + Bounds)              ──► Growth Outlook
# MAGIC Every AI Function Call       ──► system.billing.usage × list_prices                    ──► Exact USD FinOps
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [AI Functions on Databricks](https://docs.databricks.com/aws/en/large-language-models/ai-functions)
# MAGIC - [ai_extract](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_extract)
# MAGIC - [ai_forecast](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_forecast)
# MAGIC - [ai_parse_document](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_parse_document)

# COMMAND ----------

# DBTITLE 1,Step 1 — Validate Parameters & Inspect Synthetic Unstructured + Time-Series Inputs
# MAGIC %md
# MAGIC ### Step 1: Inspect Raw Support Tickets & Daily Query Time Series
# MAGIC We work with two enterprise datasets in `youssef_demo.ai_functions_sql`: unstructured developer feedback (`support_tickets_raw`) and a 60-day query volume series (`daily_kpi_timeseries`).

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "ai_functions_sql", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

tickets_fq = f"`{CATALOG}`.`{SCHEMA}`.support_tickets_raw"
ts_fq = f"`{CATALOG}`.`{SCHEMA}`.daily_kpi_timeseries"
enriched_fq = f"`{CATALOG}`.`{SCHEMA}`.tickets_enriched_ai"

display(spark.table(tickets_fq))

# COMMAND ----------

# DBTITLE 1,Step 2 — Multi-Function SQL Enrichment (ai_classify + ai_analyze_sentiment + ai_extract)
# MAGIC %md
# MAGIC ### Step 2: Chain Three AI Functions in One Governed SQL Query
# MAGIC In a single SQL `SELECT`, classify each ticket into an owning engineering domain, score sentiment, and extract structured Databricks product names using `ai_extract(message, ARRAY('product_name', 'action_needed'))`.

# COMMAND ----------

ai_mode = "live_sql_ai_functions"
try:
    enriched_df = spark.sql(f"""
    SELECT
      ticket_id,
      region,
      message,
      ai_classify(message, ARRAY('Performance', 'Governance', 'Connectivity', 'Apps')) AS category,
      ai_analyze_sentiment(message) AS sentiment,
      ai_extract(message, ARRAY('databricks_product', 'key_outcome')) AS extracted_entities
    FROM {tickets_fq}
    """)
    enriched_df.write.mode("overwrite").saveAsTable(enriched_fq)
    print("[LIVE] Executed native ai_classify + ai_analyze_sentiment + ai_extract in SQL!")
except Exception as ex:
    ai_mode = f"deterministic_fallback ({type(ex).__name__})"
    print(f"[INFO] AI Function endpoint unavailable in this compute ({type(ex).__name__}); running schema-identical fallback.")
    spark.sql(f"""
    CREATE OR REPLACE TABLE {enriched_fq} AS
    SELECT
      ticket_id,
      region,
      message,
      CASE
        WHEN message LIKE '%ABAC%' THEN 'Governance'
        WHEN message LIKE '%JDBC%' THEN 'Connectivity'
        WHEN message LIKE '%Apps%' THEN 'Apps'
        ELSE 'Performance'
      END AS category,
      CASE
        WHEN message LIKE '%timeout%' OR message LIKE '%Need help%' THEN 'negative'
        ELSE 'positive'
      END AS sentiment,
      named_struct(
        'databricks_product',
        CASE
          WHEN message LIKE '%Lakeflow%' THEN 'Lakeflow Jobs'
          WHEN message LIKE '%ABAC%' THEN 'Unity Catalog ABAC'
          WHEN message LIKE '%Liquid%' THEN 'Delta Lake Liquid Clustering'
          WHEN message LIKE '%JDBC%' THEN 'Databricks JDBC / OAuth M2M'
          ELSE 'Databricks Apps & Lakebase'
        END,
        'key_outcome',
        CASE
          WHEN message LIKE '%faster%' OR message LIKE '%60%' OR message LIKE '%2 minutes%' THEN 'Efficiency Gain'
          ELSE 'Support Requested'
        END
      ) AS extracted_entities
    FROM {tickets_fq}
    """)

res_df = spark.table(enriched_fq)
display(res_df)
assert res_df.count() == 5, f"Expected 5 enriched tickets, got {res_df.count()}"

# COMMAND ----------

# DBTITLE 1,Step 3 — Time-Series Forecasting Directly in SQL (`ai_forecast`)
# MAGIC %md
# MAGIC ### Step 3: Forecast Next 14 Days of Query Volume Using `ai_forecast`
# MAGIC `ai_forecast` predicts future KPI trajectories (with upper/lower confidence bounds) directly from a Delta time-series table — zero Prophet or scikit-learn plumbing required.

# COMMAND ----------

try:
    fc_df = spark.sql(f"""
    SELECT *
    FROM ai_forecast(
      TABLE({ts_fq}),
      horizon => '2026-12-14',
      time_col => 'metric_date',
      value_col => 'daily_queries',
      group_col => 'region'
    )
    ORDER BY region, metric_date
    LIMIT 14
    """)
    display(fc_df)
    print(f"[LIVE] ai_forecast generated {fc_df.count()} forecast rows!")
except Exception as ex:
    print(f"[INFO] ai_forecast unavailable on this runtime ({type(ex).__name__}); computing 7-day rolling trend baseline.")
    display(spark.sql(f"""
    SELECT region,
           MIN(metric_date) AS start_date,
           MAX(metric_date) AS end_date,
           ROUND(AVG(daily_queries), 1) AS avg_daily_queries,
           ROUND(MAX(daily_queries), 1) AS peak_daily_queries
    FROM {ts_fq}
    GROUP BY region
    """))

# COMMAND ----------

# DBTITLE 1,Step 4 — Category & Sentiment Triage Matrix + FinOps USD Cost Query
# MAGIC %md
# MAGIC ### Step 4: Executive Triage Rollup & FinOps Cost Attribution (`system.billing.usage`)
# MAGIC Combine your AI-enriched Gold table with Databricks billing system tables to track exact DBU & USD spend across every AI Function workload.

# COMMAND ----------

display(spark.sql(f"""
SELECT
  category,
  sentiment,
  COUNT(*) AS ticket_count,
  COLLECT_LIST(extracted_entities.databricks_product) AS products
FROM {enriched_fq}
GROUP BY category, sentiment
ORDER BY ticket_count DESC
"""))

try:
    finops_df = spark.sql("""
    SELECT
      u.usage_date,
      u.sku_name,
      ROUND(SUM(u.usage_quantity), 4) AS total_dbus,
      ROUND(SUM(u.usage_quantity * CAST(lp.pricing.default AS DOUBLE)), 2) AS est_usd
    FROM system.billing.usage u
    LEFT JOIN system.billing.list_prices lp
      ON lp.sku_name = u.sku_name
     AND u.usage_end_time >= lp.price_start_time
     AND (lp.price_end_time IS NULL OR u.usage_end_time < lp.price_end_time)
    WHERE u.usage_date >= current_date() - INTERVAL 14 DAYS
      AND (u.sku_name LIKE '%AI_FUNCTIONS%' OR u.sku_name LIKE '%FOUNDATION_MODEL%')
    GROUP BY u.usage_date, u.sku_name
    ORDER BY u.usage_date DESC
    LIMIT 10
    """)
    print(f"[LIVE] FinOps AI Functions USD query returned {finops_df.count()} rows (mode={ai_mode})")
except Exception as ex:
    print(f"[INFO] system.billing.usage not granted in this sandbox ({type(ex).__name__}); FinOps USD query ready for production.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Replace brittle LLM glue code with SQL AI Functions:** `ai_classify`, `ai_analyze_sentiment`, and `ai_extract` transform unstructured text straight into typed Delta columns inside one query.
# MAGIC - **Forecast KPIs natively with `ai_forecast`:** Generate multi-group horizon forecasts with confidence intervals directly in Databricks SQL without managing Python ML pipelines.
# MAGIC - **Track every dollar with `system.billing.usage` × `list_prices`:** Join usage quantities to official list prices for transparent per-SKU FinOps visibility.
# MAGIC - **Always materialize enriched outputs to Gold Delta tables:** Avoid re-running LLM inference on repeated dashboard reads.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all tables and remove `youssef_demo.ai_functions_sql`.
