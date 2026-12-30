# Databricks notebook source
# DBTITLE 1,Managed Apache Iceberg & Iceberg REST Views in Unity Catalog
# MAGIC %md
# MAGIC # Managed Apache Iceberg & Iceberg REST Catalog Views in Unity Catalog
# MAGIC Unity Catalog natively supports **Delta Lake and Apache Iceberg** — enabling external Iceberg engines (Trino, DuckDB, Snowflake, Spark OSS) to read tables & governed SQL views via the **Iceberg REST Catalog API** without duplicating a single byte.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Apache Iceberg tables in Databricks](https://docs.databricks.com/aws/en/iceberg/)
# MAGIC - [Universal Format (UniForm)](https://docs.databricks.com/aws/en/delta/uniform)

# COMMAND ----------

import re
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "managed_iceberg_unity_catalog", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# COMMAND ----------

# DBTITLE 1,1. Verify Iceberg Metadata Properties & Create Governed View Exposed via Iceberg REST API
props = spark.sql(f"SHOW TBLPROPERTIES `{CATALOG}`.`{SCHEMA}`.shipments_iceberg_uniform")
display(props)

spark.sql(f"""
CREATE OR REPLACE VIEW `{CATALOG}`.`{SCHEMA}`.shipments_emea_view AS
SELECT shipment_id, carrier, weight_kg, ship_date
FROM `{CATALOG}`.`{SCHEMA}`.shipments_iceberg_uniform
WHERE region = 'EMEA'
""")
emea_df = spark.table(f"`{CATALOG}`.`{SCHEMA}`.shipments_emea_view")
display(emea_df)
assert emea_df.count() == 20, f"Expected 20 EMEA shipments, got {emea_df.count()}"
print("Verified Delta + Iceberg UniForm table & governed view cleanly. Run 99_cleanup.py when done.")
