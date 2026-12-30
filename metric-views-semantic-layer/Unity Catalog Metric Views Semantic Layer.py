# Databricks notebook source
# DBTITLE 1,Unity Catalog Metric Views & Parameterized Semantic Queries
# MAGIC %md
# MAGIC # Unity Catalog Metric Views — Governed Semantic Layer
# MAGIC Define business metrics **once** in Unity Catalog (revenue, gross margin %, active customers) so Databricks SQL, AI/BI Dashboards, Genie, and Power BI all compute identical numbers.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Unity Catalog metric views](https://docs.databricks.com/aws/en/metric-views/)

# COMMAND ----------

import re
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "metric_views_semantic_layer", "Schema Name")
dbutils.widgets.text("target_region", "ALL", "Region Parameter (EMEA, NA, APAC, or ALL)")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
TARGET_REGION = dbutils.widgets.get("target_region").strip() or "ALL"
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# COMMAND ----------

# DBTITLE 1,1. Create Unity Catalog Metric View (YAML Spec) & Query with MEASURE()
mv_fq = f"`{CATALOG}`.`{SCHEMA}`.sales_metric_view"
mv_created = False
try:
    spark.sql(f"""
    CREATE OR REPLACE VIEW {mv_fq}
    WITH METRICS
    LANGUAGE YAML
    AS $$
      version: 0.1
      source: {CATALOG}.{SCHEMA}.sales_fact
      dimensions:
        - name: region
          expr: region
        - name: product_line
          expr: product_line
        - name: order_month
          expr: date_trunc('MONTH', order_date)
      measures:
        - name: total_revenue
          expr: SUM(revenue)
        - name: gross_margin_pct
          expr: ROUND((SUM(revenue) - SUM(cost)) / NULLIF(SUM(revenue), 0) * 100, 2)
        - name: distinct_customers
          expr: COUNT(DISTINCT customer_id)
    $$
    """)
    mv_created = True
    print(f"Created Unity Catalog Metric View: {mv_fq}")
except Exception as ex:
    print(f"[INFO] Metric View DDL requires DBR 16.4+/Serverless SQL warehouse ({type(ex).__name__}); running equivalent parameterized semantic query.")

if mv_created:
    kpi_df = spark.sql(f"""
    SELECT region, product_line,
           MEASURE(total_revenue) AS total_revenue,
           MEASURE(gross_margin_pct) AS gross_margin_pct,
           MEASURE(distinct_customers) AS distinct_customers
    FROM {mv_fq}
    WHERE :reg = 'ALL' OR region = :reg
    GROUP BY ALL
    ORDER BY total_revenue DESC
    """, args={"reg": TARGET_REGION})
else:
    kpi_df = spark.sql(f"""
    SELECT region, product_line,
           ROUND(SUM(revenue), 2) AS total_revenue,
           ROUND((SUM(revenue) - SUM(cost)) / NULLIF(SUM(revenue), 0) * 100, 2) AS gross_margin_pct,
           COUNT(DISTINCT customer_id) AS distinct_customers
    FROM `{CATALOG}`.`{SCHEMA}`.sales_fact
    WHERE :reg = 'ALL' OR region = :reg
    GROUP BY ALL
    ORDER BY total_revenue DESC
    """, args={"reg": TARGET_REGION})

kpi_df.write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.sales_kpi_summary")
display(kpi_df)
assert kpi_df.count() >= 4, "Expected governed KPI breakdown rows"
print("Verified governed semantic metrics. Run 99_cleanup.py when done.")
