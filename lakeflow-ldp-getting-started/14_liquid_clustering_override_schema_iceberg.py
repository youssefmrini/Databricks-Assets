# Databricks notebook source
# DBTITLE 1,14 — Automatic Liquid Clustering, Partial Schema Override, Generated Columns & Managed Iceberg
# MAGIC %md
# MAGIC # 14 · Automatic Liquid Clustering (`cluster_by_auto`), Partial Schema Override (`override_schema`), Generated Columns & Managed Iceberg (`format="iceberg"`)
# MAGIC
# MAGIC **Real use case: Zero-Tuning Open Table Formats.** Gold and Bronze tables are queried by region and by month, but nobody wants to hand-tune physical layout. Liquid clustering should pick the keys automatically, and the same pipeline should be able to publish an Iceberg-readable copy for external engines.
# MAGIC
# MAGIC **Why It's Useful:**
# MAGIC - **`cluster_by=[...]`**: fixed liquid clustering keys. The live `orders_bronze_st` uses `cluster_by=["region"]`.
# MAGIC - **`cluster_by_auto=True`**: Databricks chooses and changes clustering keys from the query workload. The live `orders_gold_by_region_mv` uses this. `cluster_by` and `cluster_by_auto` are mutually exclusive.
# MAGIC - **`CLUSTER BY AUTO`** in SQL: the same automatic behavior for a Delta table you create yourself.
# MAGIC - **`override_schema`** (Beta, Python): declare only the columns you need to type-pin, and let the rest be inferred.
# MAGIC - **Generated columns**: `GENERATED ALWAYS AS (...)` derives values such as `order_month` once, at write time.
# MAGIC - **`format="iceberg"`** (Public Preview): managed Apache Iceberg tables from a pipeline, readable by Iceberg engines.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Use liquid clustering](https://docs.databricks.com/aws/en/delta/clustering)
# MAGIC - [Automatic liquid clustering](https://docs.databricks.com/aws/en/delta/clustering#automatic-liquid-clustering)
# MAGIC - [Python `@dp.table` reference](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-table)
# MAGIC - [Managed Apache Iceberg tables in Lakeflow](https://docs.databricks.com/aws/en/ldp/iceberg)

# COMMAND ----------

import ast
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

# Step 1: Inspect clustering on the live pipeline tables
def clustering(fq, is_table=True):
    p = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {fq}").collect()}
    detail_cols = "n/a (materialized view)"
    if is_table:
        d = spark.sql(f"DESCRIBE DETAIL {fq}").collect()[0]
        detail_cols = str(d["clusteringColumns"])
    return {
        "clusteringColumns (detail)": detail_cols,
        "clusterByAuto (tblprop)": p.get("clusterByAuto", "<unset>"),
        "clusteringColumns (tblprop)": p.get("clusteringColumns", "<unset>"),
    }

bronze = clustering(f"{SCHEMA_FQ}.orders_bronze_st")
gold = clustering(f"{SCHEMA_FQ}.orders_gold_by_region_mv", is_table=False)
display(spark.createDataFrame(
    [(k, bronze[k], gold[k]) for k in bronze],
    ["property", "orders_bronze_st (cluster_by)", "orders_gold_by_region_mv (cluster_by_auto)"],
))
assert "region" in bronze["clusteringColumns (detail)"], "Bronze should cluster by region"
assert gold["clusterByAuto (tblprop)"] == "true", "Gold MV should use automatic liquid clustering"
print("Verified fixed clustering on Bronze and automatic clustering on Gold.")

# COMMAND ----------

# Step 2: CLUSTER BY AUTO on a Delta table with a generated column
DEMO_FQ = f"{SCHEMA_FQ}.clustered_orders_demo"
spark.sql(f"DROP TABLE IF EXISTS {DEMO_FQ}")
spark.sql(f"""
CREATE TABLE {DEMO_FQ} (
  order_id STRING,
  region STRING,
  amount_usd DECIMAL(12, 2),
  order_ts TIMESTAMP,
  order_month STRING GENERATED ALWAYS AS (date_format(order_ts, 'yyyy-MM'))
) USING DELTA
CLUSTER BY AUTO
""")
spark.sql(f"""
INSERT INTO {DEMO_FQ} (order_id, region, amount_usd, order_ts) VALUES
  ('O-201', 'us', 420.00, TIMESTAMP'2026-11-03 10:00:00'),
  ('O-202', 'eu', 890.00, TIMESTAMP'2026-11-15 08:30:00'),
  ('O-203', 'apac', 310.00, TIMESTAMP'2026-12-01 16:45:00'),
  ('O-204', 'us', 610.00, TIMESTAMP'2026-12-02 12:10:00')
""")

demo_props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {DEMO_FQ}").collect()}
print("clusterByAuto on clustered_orders_demo:", demo_props.get("clusterByAuto"))
months = spark.sql(f"SELECT order_month, COUNT(*) AS orders FROM {DEMO_FQ} GROUP BY order_month ORDER BY order_month")
display(months)
assert demo_props.get("clusterByAuto") == "true"
assert months.count() == 2, "Two distinct order months expected (2026-11 and 2026-12)"
print("CLUSTER BY AUTO and the generated column order_month verified.")

# COMMAND ----------

# Step 3: Pipeline templates for override_schema, cluster_by_auto and managed Iceberg.
# Parsed with ast so the syntax is verified; the Iceberg and override_schema options are Beta or Public Preview.
TEMPLATES = {
    "partial_schema_override": '''
from pyspark import pipelines as dp

@dp.table(
    name="orders_typed",
    cluster_by_auto=True,
    override_schema="order_id STRING, amount_usd DECIMAL(12, 2)",
)
def orders_typed():
    return spark.readStream.table("orders_bronze_st")
''',
    "managed_iceberg": '''
from pyspark import pipelines as dp

@dp.table(name="orders_iceberg_export", format="iceberg", cluster_by=["region"])
def orders_iceberg_export():
    return spark.read.table("orders_silver_clean")
''',
}
for name, code in TEMPLATES.items():
    ast.parse(code)
    print(f"{name}: syntax OK")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - **Pick one clustering mode**: `cluster_by=[...]` when you know the access pattern, `cluster_by_auto=True` when the workload should decide. They cannot be combined.
# MAGIC - **Automatic clustering removes tuning**: the live Gold MV and the `CLUSTER BY AUTO` demo table need no manual `OPTIMIZE` or `ZORDER` work.
# MAGIC - **Type-pin with `override_schema`**: declare only the columns whose type matters and let the rest infer.
# MAGIC - **Generated columns** keep derived keys such as `order_month` consistent across every writer.
# MAGIC - **Iceberg for interoperability**: `format="iceberg"` publishes a managed Iceberg table that external Iceberg engines can read, still governed by Unity Catalog.
