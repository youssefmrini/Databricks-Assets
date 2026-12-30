# Databricks notebook source
# DBTITLE 1,VARIANT Semi-Structured SQL & Manipulation Functions
# MAGIC %md
# MAGIC # Querying & Transforming Semi-Structured JSON with `VARIANT`
# MAGIC Demonstrates native Databricks `VARIANT` storage & SQL manipulation functions — fast shredded storage without brittle JSON string parsing:
# MAGIC - `parse_json(...)` & colon path navigation (`payload:customer.tier::string`)
# MAGIC - `variant_get` / `try_variant_get` for typed extraction
# MAGIC - `schema_of_variant_agg(payload)` for automatic schema discovery
# MAGIC - `variant_explode(payload:items)` to unnest arrays cleanly in SQL
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Query variant data](https://docs.databricks.com/aws/en/semi-structured/variant)
# MAGIC - [variant_get function](https://docs.databricks.com/aws/en/sql/language-manual/functions/variant_get)

# COMMAND ----------

import re
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "variant_semi_structured_sql", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# COMMAND ----------

# DBTITLE 1,1. Discover Evolving Schema Automatically with schema_of_variant_agg
schema_df = spark.sql(f"SELECT schema_of_variant_agg(payload) AS inferred_schema FROM `{CATALOG}`.`{SCHEMA}`.raw_webhook_events")
display(schema_df)

# COMMAND ----------

# DBTITLE 1,2. Extract Nested Fields & Explode Arrays into Curated Delta Table
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.parsed_webhook_metrics AS
SELECT
  e.event_id,
  e.payload:type::string AS event_type,
  e.payload:region::string AS region,
  try_variant_get(e.payload, '$.customer.tier', 'STRING') AS customer_tier,
  try_variant_get(e.payload, '$.customer.seats', 'INT') AS seats,
  item.value:sku::string AS sku,
  item.value:qty::int AS qty,
  item.value:price::double AS unit_price,
  item.value:qty::int * item.value:price::double AS line_total
FROM `{CATALOG}`.`{SCHEMA}`.raw_webhook_events e
LEFT JOIN LATERAL variant_explode(e.payload:items) AS item
""")

out_df = spark.table(f"`{CATALOG}`.`{SCHEMA}`.parsed_webhook_metrics")
display(out_df)
cnt = out_df.count()
assert cnt >= 4, f"Expected >= 4 parsed rows, got {cnt}"
print(f"Verified VARIANT extraction & explode: {cnt} rows materialized. Run 99_cleanup.py when done.")
