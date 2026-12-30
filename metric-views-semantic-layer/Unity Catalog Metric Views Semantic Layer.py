# Databricks notebook source
# DBTITLE 1,Unity Catalog Metric Views — Advanced Getting Started & Zero-Drift Semantic Layer
# MAGIC %md
# MAGIC # Unity Catalog Metric Views: Governed Semantic Layer & Parameterized KPIs
# MAGIC
# MAGIC When Finance computes **Gross Margin %** in Power BI, Marketing computes it in a SQL dashboard, and analysts compute it in notebooks, definitions silently drift. **Unity Catalog Metric Views** define governed **dimensions, measures, and ratios once in YAML** so SQL, AI/BI Dashboards, Genie, and Power BI DirectQuery all return identical numbers at any granularity.
# MAGIC
# MAGIC ```
# MAGIC sales_fact (Delta) ──► CREATE VIEW ... WITH METRICS LANGUAGE YAML (Governed Measures & Ratios)
# MAGIC                    ──► SELECT ... MEASURE(total_revenue), MEASURE(gross_margin_pct) GROUP BY ALL
# MAGIC                    ──► Guaranteed Identical Ratio Math Across Region, Product Line, & Month
# MAGIC                    ──► Publish Directly to AI/BI Dashboards, Genie, & Power BI DirectQuery
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Unity Catalog metric views](https://docs.databricks.com/aws/en/metric-views/)
# MAGIC - [Query metric views with MEASURE()](https://docs.databricks.com/aws/en/metric-views/query)

# COMMAND ----------

# DBTITLE 1,Step 1 — Validate Parameters & Inspect Base Star-Schema Fact Table
# MAGIC %md
# MAGIC ### Step 1: Inspect the Underlying Fact Table (`sales_fact`)
# MAGIC Every Metric View sits cleanly over governed Unity Catalog Delta or Apache Iceberg tables — no separate OLAP cube refresh required.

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

fact_fq = f"`{CATALOG}`.`{SCHEMA}`.sales_fact"
mv_fq = f"`{CATALOG}`.`{SCHEMA}`.sales_metric_view"
summary_fq = f"`{CATALOG}`.`{SCHEMA}`.sales_kpi_summary"

display(spark.sql(f"SELECT * FROM {fact_fq} LIMIT 8"))

# COMMAND ----------

# DBTITLE 1,Step 2 — Define Governed Unity Catalog Metric View (YAML Specification)
# MAGIC %md
# MAGIC ### Step 2: Create a Multi-Measure YAML Metric View (`WITH METRICS LANGUAGE YAML`)
# MAGIC Notice how non-additive ratio measures like **`gross_margin_pct`** and **`revenue_per_customer`** are defined once as true ratio expressions (`SUM(...) / SUM(...)`) — preventing the classic BI bug of averaging pre-computed percentages!

# COMMAND ----------

mv_created = False
try:
    spark.sql(f"""
    CREATE OR REPLACE VIEW {mv_fq}
    WITH METRICS
    LANGUAGE YAML
    COMMENT 'Governed enterprise sales KPIs for Databricks SQL, AI/BI, Genie, and Power BI'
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
        - name: total_cost
          expr: SUM(cost)
        - name: gross_profit
          expr: SUM(revenue - cost)
        - name: gross_margin_pct
          expr: ROUND((SUM(revenue) - SUM(cost)) / NULLIF(SUM(revenue), 0) * 100, 2)
        - name: distinct_customers
          expr: COUNT(DISTINCT customer_id)
        - name: revenue_per_customer
          expr: ROUND(SUM(revenue) / NULLIF(COUNT(DISTINCT customer_id), 0), 2)
    $$
    """)
    mv_created = True
    print(f"[LIVE] Created Unity Catalog Metric View: {mv_fq}")
except Exception as ex:
    print(f"[INFO] Metric View YAML DDL requires DBR 16.4+ / Serverless SQL ({type(ex).__name__}); executing equivalent governed SQL fallback.")

# COMMAND ----------

# DBTITLE 1,Step 3 — Query Governed Measures Across Multiple Grains with Named Parameters
# MAGIC %md
# MAGIC ### Step 3: Slice the Same Governed Measures at Any Grain (`MEASURE(...)` + `:target_region`)
# MAGIC Watch the exact same `MEASURE(gross_margin_pct)` and `MEASURE(revenue_per_customer)` recompute accurately whether grouped by `(region, product_line)` or rolled up by `order_month`.

# COMMAND ----------

if mv_created:
    by_region_product = spark.sql(f"""
    SELECT
      region,
      product_line,
      ROUND(MEASURE(total_revenue), 2) AS total_revenue,
      ROUND(MEASURE(gross_profit), 2) AS gross_profit,
      MEASURE(gross_margin_pct) AS gross_margin_pct,
      MEASURE(distinct_customers) AS distinct_customers,
      MEASURE(revenue_per_customer) AS revenue_per_customer
    FROM {mv_fq}
    WHERE :reg = 'ALL' OR region = :reg
    GROUP BY ALL
    ORDER BY total_revenue DESC
    """, args={"reg": TARGET_REGION})

    by_month = spark.sql(f"""
    SELECT
      order_month,
      ROUND(MEASURE(total_revenue), 2) AS total_revenue,
      MEASURE(gross_margin_pct) AS gross_margin_pct,
      MEASURE(distinct_customers) AS distinct_customers
    FROM {mv_fq}
    WHERE :reg = 'ALL' OR region = :reg
    GROUP BY ALL
    ORDER BY order_month
    """, args={"reg": TARGET_REGION})
else:
    by_region_product = spark.sql(f"""
    SELECT
      region,
      product_line,
      ROUND(SUM(revenue), 2) AS total_revenue,
      ROUND(SUM(revenue - cost), 2) AS gross_profit,
      ROUND((SUM(revenue) - SUM(cost)) / NULLIF(SUM(revenue), 0) * 100, 2) AS gross_margin_pct,
      COUNT(DISTINCT customer_id) AS distinct_customers,
      ROUND(SUM(revenue) / NULLIF(COUNT(DISTINCT customer_id), 0), 2) AS revenue_per_customer
    FROM {fact_fq}
    WHERE :reg = 'ALL' OR region = :reg
    GROUP BY ALL
    ORDER BY total_revenue DESC
    """, args={"reg": TARGET_REGION})

    by_month = spark.sql(f"""
    SELECT
      date_trunc('MONTH', order_date) AS order_month,
      ROUND(SUM(revenue), 2) AS total_revenue,
      ROUND((SUM(revenue) - SUM(cost)) / NULLIF(SUM(revenue), 0) * 100, 2) AS gross_margin_pct,
      COUNT(DISTINCT customer_id) AS distinct_customers
    FROM {fact_fq}
    WHERE :reg = 'ALL' OR region = :reg
    GROUP BY ALL
    ORDER BY order_month
    """, args={"reg": TARGET_REGION})

display(by_region_product)
display(by_month)

# COMMAND ----------

# DBTITLE 1,Step 4 — Zero-Drift Mathematical Reconciliation & Materialization
# MAGIC %md
# MAGIC ### Step 4: Verify Zero Metric Drift Across Granularities
# MAGIC Prove that summing `total_revenue` across `(region, product_line)` equals summing `total_revenue` across `order_month` to the exact cent.

# COMMAND ----------

by_region_product.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(summary_fq)
rev_rp = round(sum(r["total_revenue"] for r in by_region_product.collect()), 2)
rev_mo = round(sum(r["total_revenue"] for r in by_month.collect()), 2)
assert abs(rev_rp - rev_mo) < 0.01, f"Metric drift detected: {rev_rp} vs {rev_mo}"
print(f"Verified zero metric drift across grains: ${rev_rp:,.2f} == ${rev_mo:,.2f} (mv_created={mv_created})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Eliminate KPI drift permanently:** Define ratio measures (`gross_margin_pct`, `revenue_per_customer`) once in Unity Catalog Metric Views so SQL, AI/BI, Genie, and Power BI never average percentages incorrectly.
# MAGIC - **Re-aggregate safely at any grain:** `MEASURE(...)` dynamically recomputes ratios over `GROUP BY ALL` across any combination of governed dimensions.
# MAGIC - **Zero cube lag:** Metric Views query Unity Catalog Delta & Iceberg tables directly with full Unity Catalog RBAC, ABAC, and lineage intact.
# MAGIC - **Parameterized self-service:** Bind `:target_region` parameters cleanly for dashboards, scheduled jobs, and Genie rooms.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all views/tables and remove `youssef_demo.metric_views_semantic_layer`.
