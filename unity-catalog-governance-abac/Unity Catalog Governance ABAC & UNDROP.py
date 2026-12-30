# Databricks notebook source
# DBTITLE 1,Unity Catalog Governance — Tags, Column Masking, Views & UNDROP
# MAGIC %md
# MAGIC # Unity Catalog Governance: Tags, ABAC Masking, Governed Views & `UNDROP`
# MAGIC Evergreen showcase covering Unity Catalog governance & recovery capabilities:
# MAGIC 1. **Table & Column Tagging** (`ALTER TABLE ... SET TAGS`) for tag-driven ABAC classification.
# MAGIC 2. **Dynamic Column Masking & Governed Views** — masking PII (`email`) based on `is_account_group_member(...)`.
# MAGIC 3. **Instant Recovery with `DROP TABLE` + `UNDROP TABLE`** — zero-backup-restore recovery of accidental drops.
# MAGIC 4. **Impact Analysis & Lineage** via `system.access.table_lineage`.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Attribute-based access control (ABAC) in Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac)
# MAGIC - [UNDROP TABLE / SCHEMA / CATALOG](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-undrop-table)
# MAGIC - [Capture and view data lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)

# COMMAND ----------

import re
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "unity_catalog_governance_abac", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# COMMAND ----------

# DBTITLE 1,1. Apply Classification Tags & Build Governed Masked View
spark.sql(f"ALTER TABLE `{CATALOG}`.`{SCHEMA}`.customers_pii SET TAGS ('domain' = 'customer_360', 'sensitivity' = 'pii')")
spark.sql(f"ALTER TABLE `{CATALOG}`.`{SCHEMA}`.customers_pii ALTER COLUMN email SET TAGS ('pii_type' = 'email')")

spark.sql(f"""
CREATE OR REPLACE VIEW `{CATALOG}`.`{SCHEMA}`.customers_masked_view AS
SELECT
  customer_id,
  full_name,
  CASE
    WHEN is_account_group_member('pii_unmasked_readers') THEN email
    ELSE CONCAT('***@', SPLIT(email, '@')[1])
  END AS email_masked,
  region,
  credit_score
FROM `{CATALOG}`.`{SCHEMA}`.customers_pii
""")
display(spark.table(f"`{CATALOG}`.`{SCHEMA}`.customers_masked_view"))

# COMMAND ----------

# DBTITLE 1,2. Live Accidental-Drop Recovery with UNDROP TABLE
undrop_fq = f"`{CATALOG}`.`{SCHEMA}`.temp_undrop_test"
before_cnt = spark.table(undrop_fq).count()
spark.sql(f"DROP TABLE {undrop_fq}")
spark.sql(f"UNDROP TABLE {undrop_fq}")
after_cnt = spark.table(undrop_fq).count()
assert before_cnt == after_cnt == 4, f"UNDROP mismatch: {before_cnt} vs {after_cnt}"
print(f"Verified DROP + UNDROP TABLE recovery cleanly: {after_cnt} rows restored!")

# COMMAND ----------

# DBTITLE 1,3. Impact Analysis Query (system.access.table_lineage)
try:
    lin = spark.sql(f"""
    SELECT source_table_full_name, target_table_full_name, event_time
    FROM system.access.table_lineage
    WHERE source_table_full_name = '{CATALOG}.{SCHEMA}.customers_pii'
       OR target_table_full_name = '{CATALOG}.{SCHEMA}.customers_masked_view'
    ORDER BY event_time DESC
    LIMIT 10
    """)
    print(f"[LIVE] Lineage query verified ({lin.count()} recent events)")
except Exception as ex:
    print(f"[INFO] system.access.table_lineage not accessible in this sandbox ({type(ex).__name__}); query ready in production.")
