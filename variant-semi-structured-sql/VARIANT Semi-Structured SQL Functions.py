# Databricks notebook source
# DBTITLE 1,VARIANT Semi-Structured SQL — Advanced Getting Started & Production Patterns
# MAGIC %md
# MAGIC # Querying & Transforming Semi-Structured JSON with `VARIANT` (Getting Started → Production)
# MAGIC
# MAGIC Storing raw JSON as `STRING` forces expensive runtime JSON re-parsing on every query, while forcing strict `STRUCT` schemas breaks pipelines whenever upstream webhooks add new fields. Databricks **`VARIANT`** gives you **schema-on-read flexibility with binary shredded performance** inside Delta Lake and Apache Iceberg.
# MAGIC
# MAGIC ```
# MAGIC Evolving JSON Webhooks ──► PARSE_JSON() into VARIANT column (Bronze)
# MAGIC                        ──► schema_of_variant_agg() (Auto Schema Drift Discovery)
# MAGIC                        ──► try_variant_get() + LATERAL variant_explode_outer() (Silver)
# MAGIC                        ──► Aggregated Revenue & Alert KPIs (Gold Delta Table)
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Query variant data in Databricks](https://docs.databricks.com/aws/en/semi-structured/variant)
# MAGIC - [variant_get & try_variant_get](https://docs.databricks.com/aws/en/sql/language-manual/functions/variant_get)
# MAGIC - [variant_explode table-valued generator](https://docs.databricks.com/aws/en/sql/language-manual/functions/variant_explode)

# COMMAND ----------

# DBTITLE 1,Step 1 — Validate Parameters & Inspect Raw VARIANT Payloads
# MAGIC %md
# MAGIC ### Step 1: Inspect Heterogeneous `VARIANT` Payloads
# MAGIC Notice how `order.created` events contain nested `items[]` arrays while `usage.alert` events introduce `threshold_pct` and an empty `items` array — all stored cleanly inside one `VARIANT` column without schema errors.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "variant_semi_structured_sql", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

raw_fq = f"`{CATALOG}`.`{SCHEMA}`.raw_webhook_events"
silver_fq = f"`{CATALOG}`.`{SCHEMA}`.parsed_webhook_metrics"

display(spark.sql(f"SELECT event_id, typeof(payload) AS col_type, to_json(payload) AS json_preview FROM {raw_fq}"))

# COMMAND ----------

# DBTITLE 1,Step 2 — Automatic Schema Drift Detection with schema_of_variant_agg & object_keys
# MAGIC %md
# MAGIC ### Step 2: Discover Evolving Schemas Automatically (`schema_of_variant_agg`)
# MAGIC Before building Silver transforms, profile every key and nested type across millions of `VARIANT` rows in a single SQL aggregate — ideal for catching unexpected upstream fields or type changes.

# COMMAND ----------

schema_profile = spark.sql(f"""
SELECT
  payload:type::string AS event_type,
  COUNT(*) AS event_count,
  schema_of_variant_agg(payload) AS merged_schema
FROM {raw_fq}
GROUP BY payload:type::string
""")
display(schema_profile)

# COMMAND ----------

# DBTITLE 1,Step 3 — Type-Safe Extraction (`try_variant_get`) & Null-Safe Checks (`is_variant_null`)
# MAGIC %md
# MAGIC ### Step 3: Safe Path Extraction vs. Strict Casting (`variant_get` vs. `try_variant_get`)
# MAGIC - Use colon shorthand (`payload:region::string`) for clean readable SQL.
# MAGIC - Use **`try_variant_get(payload, '$.threshold_pct', 'INT')`** whenever fields are optional or may carry unexpected string values — it safely returns `NULL` instead of failing your entire batch job!

# COMMAND ----------

safe_extract = spark.sql(f"""
SELECT
  event_id,
  payload:type::string AS event_type,
  payload:region::string AS region,
  try_variant_get(payload, '$.customer.tier', 'STRING') AS customer_tier,
  try_variant_get(payload, '$.customer.seats', 'INT') AS seats,
  try_variant_get(payload, '$.threshold_pct', 'INT') AS alert_threshold_pct,
  is_variant_null(payload:threshold_pct) AS is_threshold_missing
FROM {raw_fq}
ORDER BY event_id
""")
display(safe_extract)

# COMMAND ----------

# DBTITLE 1,Step 4 — Unnest Nested Arrays with LATERAL variant_explode_outer into Silver Delta Table
# MAGIC %md
# MAGIC ### Step 4: Unnest Variable-Length Arrays (`LATERAL variant_explode_outer`)
# MAGIC `LEFT JOIN LATERAL variant_explode(payload:items)` (or `variant_explode_outer`) explodes every line item into its own typed row while **preserving events with empty arrays** (such as `usage.alert`), preventing silent data loss!

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {silver_fq} AS
SELECT
  e.event_id,
  e.payload:type::string AS event_type,
  e.payload:region::string AS region,
  try_variant_get(e.payload, '$.customer.tier', 'STRING') AS customer_tier,
  try_variant_get(e.payload, '$.customer.seats', 'INT') AS seats,
  try_variant_get(e.payload, '$.threshold_pct', 'INT') AS alert_threshold_pct,
  item.pos AS line_index,
  item.value:sku::string AS sku,
  item.value:qty::int AS qty,
  item.value:price::double AS unit_price,
  ROUND(COALESCE(item.value:qty::int * item.value:price::double, 0.0), 2) AS line_total_usd
FROM {raw_fq} e
LEFT JOIN LATERAL variant_explode(e.payload:items) AS item
""")

silver_df = spark.table(silver_fq)
display(silver_df)

# Verify zero silent drop of empty-array events and exact revenue math
assert silver_df.filter("event_type = 'usage.alert'").count() == 1, "Empty-array alert event must be preserved!"
total_rev = spark.sql(f"SELECT ROUND(SUM(line_total_usd), 2) AS rev FROM {silver_fq}").collect()[0]["rev"]
assert total_rev == 2510.0, f"Unexpected revenue sum: {total_rev}"

# COMMAND ----------

# DBTITLE 1,Step 5 — Gold Analytical Rollup by Region & Customer Tier
# MAGIC %md
# MAGIC ### Step 5: Gold Revenue & Seat Rollup Directly from Parsed `VARIANT` Output
# MAGIC Verify downstream analytics run with native columnar speed once curated into typed Silver columns.

# COMMAND ----------

gold_df = spark.sql(f"""
SELECT
  region,
  customer_tier,
  COUNT(DISTINCT event_id) AS events,
  COUNT(sku) AS line_items,
  ROUND(SUM(line_total_usd), 2) AS total_revenue_usd
FROM {silver_fq}
GROUP BY region, customer_tier
ORDER BY total_revenue_usd DESC
""")
display(gold_df)
print(f"Verified end-to-end VARIANT pipeline: total_revenue_usd = ${total_rev:,.2f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Ingest raw evolving JSON with `PARSE_JSON(...)` into `VARIANT`:** Avoids brittle Bronze schemas while delivering dramatically faster reads than `STRING` + `get_json_object`.
# MAGIC - **Profile schema drift continuously with `schema_of_variant_agg(payload)`:** Automatically surface new webhook properties or type mismatches per event type.
# MAGIC - **Always prefer `try_variant_get(...)` for optional/untrusted fields:** Prevents a single malformed payload from crashing production ETL jobs.
# MAGIC - **Use `LEFT JOIN LATERAL variant_explode(...)` to preserve empty arrays:** Keeps alert/control events alongside multi-item order payloads without silent row loss.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all tables and remove `youssef_demo.variant_semi_structured_sql`.
