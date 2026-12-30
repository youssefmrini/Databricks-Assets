# Databricks notebook source
# DBTITLE 1,Lakeflow Designer — Sort SQL Expressions & Instant Parameters Showcase
# MAGIC %md
# MAGIC # Lakeflow Designer Updates: Sort SQL Expressions & Instant Parameter Updates
# MAGIC
# MAGIC Lakeflow Designer compiles visual pipeline operators directly into **real Databricks SQL / Spark Declarative Pipelines code**. This notebook demonstrates the exact SQL semantics behind the December 29, 2026 Lakeflow Designer updates:
# MAGIC
# MAGIC 1. **Sort Operator SQL Expressions:** Sort rows accept arbitrary SQL expressions — e.g., `ORDER BY length(customer_name) DESC, order_amount DESC` or `CASE` tier priority — without needing a separate upstream computed column.
# MAGIC 2. **All N Columns Deterministic Ordering:** Expand all schema columns into a deterministic full-row `ORDER BY` (matching the Sort panel's **All N columns** option).
# MAGIC 3. **Instant Parameterized Pipeline Transforms:** Parameter edits (`:min_order_amount`, `:region_filter`) bind directly into Spark SQL queries for immediate preview refresh and reproducible production runs.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Lakeflow Designer Sort Operator](https://docs.databricks.com/aws/en/designer/built-in-operators#sort)
# MAGIC - [Lakeflow Designer Parameters](https://docs.databricks.com/aws/en/designer/parameters#define)
# MAGIC - [Lakeflow Designer Production Pipelines](https://docs.databricks.com/aws/en/designer/production)

# COMMAND ----------

# DBTITLE 1,1. Load instant pipeline parameters
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_designer_sort_sql_instant_params", "Schema Name")
dbutils.widgets.text("min_order_amount", "100", "Minimum Order Amount")
dbutils.widgets.text("region_filter", "EMEA", "Region Filter (EMEA, NA, APAC, or ALL)")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
MIN_ORDER_AMOUNT = float(dbutils.widgets.get("min_order_amount").strip() or "100")
REGION_FILTER = dbutils.widgets.get("region_filter").strip() or "EMEA"

print(f"Table: `{CATALOG}`.`{SCHEMA}`.raw_orders | min_order_amount={MIN_ORDER_AMOUNT} | region_filter={REGION_FILTER}")

# COMMAND ----------

# DBTITLE 1,2. Sort SQL Expression — ORDER BY length(customer_name) DESC + Parameter Binding
expr_sorted_df = spark.sql(
    f"""
    SELECT
      order_id,
      customer_name,
      length(customer_name) AS name_len,
      region,
      tier,
      order_amount,
      order_ts
    FROM `{CATALOG}`.`{SCHEMA}`.raw_orders
    WHERE order_amount >= :min_amt
      AND (:region = 'ALL' OR region = :region)
    ORDER BY
      length(customer_name) DESC,
      CASE tier WHEN 'Enterprise' THEN 1 WHEN 'Growth' THEN 2 ELSE 3 END ASC,
      order_amount DESC
    """,
    args={"min_amt": MIN_ORDER_AMOUNT, "region": REGION_FILTER},
)

display(expr_sorted_df)
rows = expr_sorted_df.collect()
assert len(rows) > 0, "Expected at least one matching order!"
# Verify exact SQL expression descending order on length(customer_name)
lengths = [r["name_len"] for r in rows]
assert lengths == sorted(lengths, reverse=True), f"Expected descending name_len, got {lengths}"
print(f"Verified SQL expression sort across {len(rows)} filtered orders: name_len sequence = {lengths}")

# COMMAND ----------

# DBTITLE 1,3. All N Columns Deterministic Sort (Matches Lakeflow Designer 'All N columns')
raw_cols = spark.table(f"`{CATALOG}`.`{SCHEMA}`.raw_orders").columns
all_cols_order = ", ".join(f"`{c}` ASC" for c in raw_cols)
print(f"Generated All-{len(raw_cols)}-Columns ORDER BY clause: {all_cols_order}")

all_cols_sorted_df = spark.sql(f"""
  SELECT *
  FROM `{CATALOG}`.`{SCHEMA}`.raw_orders
  ORDER BY {all_cols_order}
""")
display(all_cols_sorted_df)

# COMMAND ----------

# DBTITLE 1,4. Materialize Curated Output Delta Table
target_tbl = f"`{CATALOG}`.`{SCHEMA}`.curated_sorted_orders"
expr_sorted_df.write.mode("overwrite").saveAsTable(target_tbl)
final_cnt = spark.table(target_tbl).count()
print(f"Materialized {final_cnt} curated rows into {target_tbl}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Sort directly on SQL expressions:** Use `ORDER BY length(customer_name) DESC` or `CASE` priority rankings directly inside the Sort operator without creating extra intermediate columns.
# MAGIC - **Use `All N columns` for deterministic tie-breaking:** Guarantees stable, reproducible ordering across full schemas during pipeline validation and regression testing.
# MAGIC - **Iterate faster with instant parameters:** Named Spark SQL parameters (`:min_amt`, `:region`) and widgets mirror Lakeflow Designer's instant parameter apply & auto-refresh preview.
# MAGIC - **Visual design, real governed code:** Every visual pipeline compiles into Unity Catalog-governed Databricks SQL / Spark Declarative Pipelines versioned cleanly in Git.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all tables and remove `youssef_demo.lakeflow_designer_sort_sql_instant_params`.
