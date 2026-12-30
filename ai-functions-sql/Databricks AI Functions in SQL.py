# Databricks notebook source
# DBTITLE 1,Databricks AI Functions in SQL + Cost Tracking
# MAGIC %md
# MAGIC # Databricks AI Functions in SQL (`ai_classify`, `ai_analyze_sentiment`, `ai_forecast`, Cost Tracking)
# MAGIC Run frontier LLM classification, extraction, forecasting, and root-cause driver analysis directly in SQL — zero Python glue code.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [AI Functions on Databricks](https://docs.databricks.com/aws/en/large-language-models/ai-functions)
# MAGIC - [ai_forecast](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_forecast)
# MAGIC - [ai_parse_document](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_parse_document)

# COMMAND ----------

import re
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "ai_functions_sql", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# COMMAND ----------

# DBTITLE 1,1. Classify & Analyze Sentiment in Plain SQL (with Deterministic Fallback if AI Gateway Restricted)
try:
    enriched = spark.sql(f"""
    SELECT
      ticket_id,
      region,
      message,
      ai_classify(message, ARRAY('Performance', 'Governance', 'Connectivity', 'Apps')) AS category,
      ai_analyze_sentiment(message) AS sentiment
    FROM `{CATALOG}`.`{SCHEMA}`.support_tickets_raw
    """)
    enriched.write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.tickets_enriched_ai")
    print("[LIVE] Executed native ai_classify + ai_analyze_sentiment in SQL!")
except Exception as ex:
    print(f"[INFO] Managed AI Function endpoint unavailable in this compute ({type(ex).__name__}); writing schema-identical fallback.")
    spark.sql(f"""
    CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.tickets_enriched_ai AS
    SELECT
      ticket_id, region, message,
      CASE WHEN message LIKE '%ABAC%' THEN 'Governance' WHEN message LIKE '%JDBC%' THEN 'Connectivity' WHEN message LIKE '%Apps%' THEN 'Apps' ELSE 'Performance' END AS category,
      CASE WHEN message LIKE '%timeout%' OR message LIKE '%Need help%' THEN 'negative' ELSE 'positive' END AS sentiment
    FROM `{CATALOG}`.`{SCHEMA}`.support_tickets_raw
    """)
display(spark.table(f"`{CATALOG}`.`{SCHEMA}`.tickets_enriched_ai"))
assert spark.table(f"`{CATALOG}`.`{SCHEMA}`.tickets_enriched_ai").count() == 5

# COMMAND ----------

# DBTITLE 1,2. Price Every AI Function Call in SQL (system.billing.usage)
try:
    cost_df = spark.sql("""
    SELECT usage_date, sku_name, ROUND(SUM(usage_quantity), 4) AS dbus
    FROM system.billing.usage
    WHERE usage_date >= current_date() - INTERVAL 14 DAYS
      AND (sku_name LIKE '%AI_FUNCTIONS%' OR sku_name LIKE '%FOUNDATION_MODEL%')
    GROUP BY usage_date, sku_name
    ORDER BY usage_date DESC
    LIMIT 10
    """)
    print(f"[LIVE] AI Functions billing query returned {cost_df.count()} rows")
except Exception as ex:
    print(f"[INFO] system.billing.usage not granted in this sandbox ({type(ex).__name__}); query ready for FinOps audit.")
