# Databricks notebook source
# DBTITLE 1,13 — Private Intermediate Tables, UC Row Filters & Column Masks in Regulated Pipelines
# MAGIC %md
# MAGIC # 13 · Private Intermediate Tables (`private=True`), UC Row Filters & Column Masks, Governed Tags & `SET OWNER TO`
# MAGIC
# MAGIC **Real use case: Regulated Enterprise Lakehouse Pipelines.** Raw customer PII flows through a pipeline. Intermediate staging data should never be published to the metastore, and anything published must be filtered by region and masked for non-privileged readers.
# MAGIC
# MAGIC **Why It's Useful:**
# MAGIC - **`@dp.table(private=True)`**: an intermediate pipeline dataset that is available to downstream flows in the same pipeline but is *not* published to the metastore. In SQL, the `PRIVATE` modifier does the same for pipeline datasets.
# MAGIC - **Row filters & column masks**: UC SQL UDFs attached with `ALTER TABLE ... SET ROW FILTER` and `ALTER COLUMN ... SET MASK`. They travel with the table, so every reader is governed.
# MAGIC - **Governed tags, ownership & multi-catalog publishing**: tags classify PII, `SET OWNER TO` hands ownership to a service principal so the pipeline keeps running when people leave, and each pipeline table can publish to a different `catalog.schema`.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Python `@dp.table` reference (private, row_filter)](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-table)
# MAGIC - [Row filters and column masks](https://docs.databricks.com/aws/en/tables/row-and-column-filters)
# MAGIC - [Unity Catalog governed tags](https://docs.databricks.com/aws/en/database-objects/tags)
# MAGIC - [Publish to multiple catalogs and schemas from a pipeline](https://docs.databricks.com/aws/en/ldp/publish-to-catalog-schema)
# MAGIC
# MAGIC **Private table note:** `orders_staging_private` in `transformations/ldp_all_features_pipeline.py` uses `@dp.table(..., private=True)`. The live Serverless run accepted it (see the check in Step 2). A *standalone* private MV or ST outside a pipeline is rejected with `STANDALONE_PRIVATE_MVST_NOT_SUPPORTED`, which is why `private` appears only in the pipeline file.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

SCHEMA_FQ = f"`{CATALOG}`.`{SCHEMA}`"

# COMMAND ----------

# Step 1: Inspect UC metadata and owners of the live pipeline tables
pipeline_tables = ["orders_bronze_st", "orders_silver_clean", "orders_gold_by_region_mv", "customers_scd2_history"]
meta = []
for t in pipeline_tables:
    r = spark.sql(f"""
        SELECT table_name, table_type, table_owner
        FROM `{CATALOG}`.information_schema.tables
        WHERE table_schema = '{SCHEMA}' AND table_name = '{t}'
    """).collect()[0]
    meta.append((r["table_name"], r["table_type"], r["table_owner"]))
display(spark.createDataFrame(meta, ["table_name", "table_type", "table_owner"]))
assert len(meta) == len(pipeline_tables), "Every pipeline dataset should appear in information_schema"

# COMMAND ----------

# Step 2: Verify the private staging dataset is NOT published to the metastore
published = {r["tableName"] for r in spark.sql(f"SHOW TABLES IN {SCHEMA_FQ}").collect()}
private_status = "NOT published (private=True honored)" if "orders_staging_private" not in published else "published to metastore"
print("orders_staging_private:", private_status)
assert "orders_staging_private" not in published, "private=True should keep the staging table out of the metastore"
print("Verified the private staging table is absent from SHOW TABLES.")

# COMMAND ----------

# Step 3: Governed demo table with PII columns
GOV_FQ = f"{SCHEMA_FQ}.governed_customers_demo"
spark.sql(f"DROP TABLE IF EXISTS {GOV_FQ}")
spark.sql(f"""
CREATE TABLE {GOV_FQ} (
  customer_id STRING,
  full_name STRING,
  email STRING,
  country STRING
) USING DELTA
""")
spark.sql(f"""
INSERT INTO {GOV_FQ} VALUES
  ('C-01', 'Alice Martin', 'alice.martin@example.com', 'FR'),
  ('C-02', 'Bob Keller', 'bob.keller@example.com', 'DE'),
  ('C-03', 'Carla Diaz', 'carla.diaz@example.com', 'US'),
  ('C-04', 'Dev Patel', 'dev.patel@example.com', 'IN')
""")

# Governed tag for PII classification
spark.sql(f"ALTER TABLE {GOV_FQ} SET TAGS ('data_classification' = 'pii', 'domain' = 'customers')")
spark.sql(f"ALTER TABLE {GOV_FQ} ALTER COLUMN email SET TAGS ('pii_type' = 'email')")

# COMMAND ----------

# Step 4: UC SQL UDFs - a column mask and a row filter
spark.sql(f"""
CREATE OR REPLACE FUNCTION {SCHEMA_FQ}.mask_email(email STRING)
RETURN CASE
  WHEN is_account_group_member('pii_readers') THEN email
  ELSE regexp_replace(email, '^[^@]+', '***')
END
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {SCHEMA_FQ}.country_row_filter(country STRING)
RETURN is_account_group_member('pii_readers') OR country IN ('US', 'DE')
""")

# Attach them to the table
spark.sql(f"ALTER TABLE {GOV_FQ} ALTER COLUMN email SET MASK {SCHEMA_FQ}.mask_email")
spark.sql(f"ALTER TABLE {GOV_FQ} SET ROW FILTER {SCHEMA_FQ}.country_row_filter ON (country)")
print("Attached column mask on email and row filter on country.")

# COMMAND ----------

# Step 5: Query as the current principal. Non-pii_readers see masked emails and only US/DE rows.
governed = spark.table(GOV_FQ).orderBy("customer_id")
display(governed)
rows = governed.collect()
masked = all(r["email"].startswith("***") for r in rows) if rows else False
reader_is_privileged = spark.sql("SELECT is_account_group_member('pii_readers') AS p").collect()[0]["p"]
if not reader_is_privileged:
    assert masked, "Email should be masked for non-pii_readers"
    assert {r["country"] for r in rows} <= {"US", "DE"}, "Row filter should hide non-US/DE rows"
    print(f"Row filter and column mask enforced: {len(rows)} visible row(s), emails masked.")
else:
    print("Current principal is in pii_readers, so masks and filters are bypassed by design.")

# COMMAND ----------

# Step 6: Governed tags and ownership metadata
try:
    tags = spark.sql(f"""
        SELECT tag_name, tag_value FROM system.information_schema.table_tags
        WHERE catalog_name = '{CATALOG}' AND schema_name = '{SCHEMA}' AND table_name = 'governed_customers_demo'
    """).collect()
    print("Table tags:", [(t["tag_name"], t["tag_value"]) for t in tags])
except Exception as exc:
    print(f"table_tags probe skipped: {str(exc)[:160]}")

# Templates (documented syntax, not executed here because they need a service principal application ID)
SET_OWNER_TEMPLATE = f"ALTER TABLE {GOV_FQ} SET OWNER TO `<service-principal-application-id>`"
MULTI_CATALOG_TEMPLATE = """
@dp.table(name="governance_catalog.curated.customers_gold")  # publish to another catalog/schema
def customers_gold():
    ...
"""
print("SET OWNER TO template:", SET_OWNER_TEMPLATE)
print("Multi-catalog publishing template:", MULTI_CATALOG_TEMPLATE.strip())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - **Keep intermediates private**: `private=True` (Python) or the `PRIVATE` modifier (SQL) keeps pipeline-only staging data out of the metastore, so consumers cannot query it by accident.
# MAGIC - **Enforce policy in the catalog**: row filters and column masks are SQL UDFs that run for every reader, so governance does not depend on each downstream notebook.
# MAGIC - **Classify with tags**: governed tags such as `data_classification = 'pii'` drive discovery and policy decisions.
# MAGIC - **Own the pipeline with a service principal**: `SET OWNER TO` keeps scheduled updates running independently of any individual user.
# MAGIC - **Publish where it belongs**: a single pipeline can publish tables to several catalogs and schemas.
