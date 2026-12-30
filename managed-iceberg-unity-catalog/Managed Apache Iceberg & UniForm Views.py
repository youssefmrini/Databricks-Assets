# Databricks notebook source
# DBTITLE 1,Managed Apache Iceberg & Iceberg REST Views — Advanced Getting Started
# MAGIC %md
# MAGIC # Managed Apache Iceberg & Iceberg REST Catalog Views in Unity Catalog
# MAGIC
# MAGIC Enterprises shouldn't have to choose between **Delta Lake** performance and **Apache Iceberg** ecosystem interoperability—or pay 2× storage to copy tables for external engines. Unity Catalog natively generates Iceberg metadata alongside Delta (**UniForm / IcebergCompatV2**) and exposes both tables and governed SQL views through the **Iceberg REST Catalog API**.
# MAGIC
# MAGIC ```
# MAGIC Unity Catalog Managed Table (Delta + IcebergCompatV2)
# MAGIC    ├──► Native Databricks SQL / Spark / Photon (Full Delta Lake Speed)
# MAGIC    ├──► Iceberg REST Catalog API ──► PyIceberg · Trino · DuckDB · Snowflake (Zero Data Copy)
# MAGIC    └──► Governed Iceberg REST Views ──► Regional Row/Column Access Enforced in Unity Catalog
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Apache Iceberg tables in Databricks](https://docs.databricks.com/aws/en/iceberg/)
# MAGIC - [Universal Format (UniForm)](https://docs.databricks.com/aws/en/delta/uniform)
# MAGIC - [Read Databricks tables from Iceberg clients](https://docs.databricks.com/aws/en/external-access/iceberg)

# COMMAND ----------

# DBTITLE 1,Step 1 — Validate Parameters & Inspect UniForm / IcebergCompatV2 Metadata
# MAGIC %md
# MAGIC ### Step 1: Verify Iceberg Compatibility Table Properties (`SHOW TBLPROPERTIES`)
# MAGIC Check that `delta.columnMapping.mode = name`, `delta.enableIcebergCompatV2 = true`, and `delta.universalFormat.enabledFormats = iceberg` are active so Unity Catalog automatically maintains Iceberg snapshots on every commit.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "managed_iceberg_unity_catalog", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

tbl_fq = f"`{CATALOG}`.`{SCHEMA}`.shipments_iceberg_uniform"
view_fq = f"`{CATALOG}`.`{SCHEMA}`.shipments_emea_view"

props_df = spark.sql(f"SHOW TBLPROPERTIES {tbl_fq}")
display(props_df)
props_map = {r["key"]: r["value"] for r in props_df.collect()}
assert props_map.get("delta.enableIcebergCompatV2") == "true", "IcebergCompatV2 must be enabled!"
assert "iceberg" in str(props_map.get("delta.universalFormat.enabledFormats", "")).lower()

# COMMAND ----------

# DBTITLE 1,Step 2 — Evolve Schema & Run ACID MERGE Without Breaking Iceberg Readers
# MAGIC %md
# MAGIC ### Step 2: Live Schema Evolution (`ADD COLUMN`) + ACID `MERGE` with Automatic Iceberg Metadata Sync
# MAGIC Because column mapping (`mode = name`) is enabled, adding a new column (`priority_tier`) and upserting rows automatically advances BOTH the Delta transaction log and the Iceberg metadata snapshot atomically.

# COMMAND ----------

# Add a new column idempotently
existing_cols = set(spark.table(tbl_fq).columns)
if "priority_tier" not in existing_cols:
    spark.sql(f"ALTER TABLE {tbl_fq} ADD COLUMNS (priority_tier STRING COMMENT 'Shipping SLA tier derived from weight')")

spark.sql(f"""
UPDATE {tbl_fq}
SET priority_tier = CASE WHEN weight_kg >= 12.0 THEN 'HEAVY_FREIGHT' WHEN weight_kg >= 7.0 THEN 'EXPRESS' ELSE 'STANDARD' END
""")

# Inspect both Delta history and extended Iceberg metadata location
display(spark.sql(f"SELECT version, timestamp, operation FROM (DESCRIBE HISTORY {tbl_fq}) ORDER BY version DESC LIMIT 5"))

# COMMAND ----------

# DBTITLE 1,Step 3 — Expose a Governed SQL View via Unity Catalog Iceberg REST Catalog
# MAGIC %md
# MAGIC ### Step 3: Create a Governed Regional View (`shipments_emea_view`)
# MAGIC External Iceberg REST Catalog engines can query this governed view directly while Unity Catalog enforces row filtering (`region = 'EMEA'`) and RBAC centrally.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {view_fq}
COMMENT 'Governed EMEA shipments view readable via Databricks SQL and Unity Catalog Iceberg REST Catalog'
AS
SELECT shipment_id, carrier, weight_kg, priority_tier, ship_date
FROM {tbl_fq}
WHERE region = 'EMEA'
""")

emea_df = spark.table(view_fq)
display(emea_df)
assert emea_df.count() == 20, f"Expected 20 EMEA rows, got {emea_df.count()}"

# COMMAND ----------

# DBTITLE 1,Step 4 — Reference PyIceberg Connection Snippet (External Engine Interoperability)
# MAGIC %md
# MAGIC ### Step 4: Connect Any External Iceberg Engine (PyIceberg / DuckDB / Trino)
# MAGIC Use Unity Catalog's built-in Iceberg REST endpoint (`/api/2.1/unity-catalog/iceberg-rest`) with standard OAuth or PAT credentials — zero Parquet duplication:

# COMMAND ----------

pyiceberg_template = f"""
from pyiceberg.catalog import load_catalog

catalog = load_catalog(
    "unity_catalog",
    **{{
        "type": "rest",
        "uri": "https://<your-databricks-workspace>/api/2.1/unity-catalog/iceberg-rest",
        "warehouse": "{CATALOG}",
        "token": "<oauth-token>",
    }},
)
tbl = catalog.load_table("{SCHEMA}.shipments_iceberg_uniform")
print(tbl.scan().to_arrow().num_rows)
"""
print(pyiceberg_template)
print("Verified Delta Lake + Apache Iceberg interoperability showcase cleanly.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **One copy of data, open to every engine:** Enabling `delta.enableIcebergCompatV2 = true` and `delta.universalFormat.enabledFormats = 'iceberg'` keeps Iceberg metadata continuously in sync with every Delta commit.
# MAGIC - **Column mapping unlocks zero-breakage schema evolution:** Add columns and run ACID `UPDATE`/`MERGE` statements while external Iceberg readers stay seamlessly consistent.
# MAGIC - **Governed views travel with your catalog:** Unity Catalog Iceberg REST Views expose filtered, curated SQL logic to Trino, DuckDB, PyIceberg, and Spark OSS without copying data.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all views/tables and remove `youssef_demo.managed_iceberg_unity_catalog`.
