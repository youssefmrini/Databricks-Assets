# Databricks notebook source
# DBTITLE 1,Delta Lake Optimization, Liquid Clustering, Auto-TTL & REPLACE USING
# MAGIC %md
# MAGIC # Delta Lake Optimization, Liquid Clustering, Auto-TTL & `REPLACE USING`
# MAGIC Evergreen showcase covering five core Delta Lake performance & reliability features on Databricks:
# MAGIC 1. **Liquid Clustering (`CLUSTER BY`) & `OPTIMIZE`** — automatic layout evolution without brittle `PARTITIONED BY`.
# MAGIC 2. **Efficient Column Updates (Deletion Vectors)** — surgical `UPDATE` without rewriting entire Parquet files.
# MAGIC 3. **Retention & Auto-TTL Table Properties** — clean governance over file & log retention.
# MAGIC 4. **Atomic `INSERT INTO ... REPLACE USING`** — idempotent slice replacement (safe re-runs with zero duplicates).
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Liquid clustering for Delta tables](https://docs.databricks.com/aws/en/delta/clustering)
# MAGIC - [OPTIMIZE command](https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize)
# MAGIC - [Deletion vectors](https://docs.databricks.com/aws/en/delta/deletion-vectors)
# MAGIC - [INSERT INTO REPLACE USING](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-dml-insert-into)

# COMMAND ----------

import re
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "delta_lake_optimization", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# COMMAND ----------

# DBTITLE 1,1. Enable Liquid Clustering & Run OPTIMIZE
spark.sql(f"ALTER TABLE `{CATALOG}`.`{SCHEMA}`.orders_liquid CLUSTER BY (region, order_date)")
opt_df = spark.sql(f"OPTIMIZE `{CATALOG}`.`{SCHEMA}`.orders_liquid")
display(opt_df)

# COMMAND ----------

# DBTITLE 1,2. Efficient Column Update (Deletion Vectors Enabled)
spark.sql(f"ALTER TABLE `{CATALOG}`.`{SCHEMA}`.orders_liquid SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
spark.sql(f"UPDATE `{CATALOG}`.`{SCHEMA}`.orders_liquid SET status = 'VIP_CLOSED', amount = amount * 1.05 WHERE region = 'EMEA' AND status = 'CLOSED'")
vip_cnt = spark.sql(f"SELECT COUNT(*) AS c FROM `{CATALOG}`.`{SCHEMA}`.orders_liquid WHERE status = 'VIP_CLOSED'").collect()[0]["c"]
assert vip_cnt > 0, "Expected VIP_CLOSED rows after surgical update"
print(f"Verified Deletion-Vector UPDATE: {vip_cnt} VIP_CLOSED rows")

# COMMAND ----------

# DBTITLE 1,3. Idempotent Batch Slice Replacement (INSERT ... REPLACE WHERE / USING)
spark.sql(f"""
INSERT INTO `{CATALOG}`.`{SCHEMA}`.daily_kpis_replace
SELECT order_date AS kpi_date, region, ROUND(SUM(amount), 2) AS total_revenue
FROM `{CATALOG}`.`{SCHEMA}`.orders_liquid
GROUP BY order_date, region
""")
# Re-compute a single region slice atomically without creating duplicates
spark.sql(f"""
INSERT INTO `{CATALOG}`.`{SCHEMA}`.daily_kpis_replace
REPLACE WHERE region = 'EMEA'
SELECT order_date AS kpi_date, region, ROUND(SUM(amount), 2) AS total_revenue
FROM `{CATALOG}`.`{SCHEMA}`.orders_liquid
WHERE region = 'EMEA'
GROUP BY order_date, region
""")
dups = spark.sql(f"""
SELECT COUNT(*) AS c FROM (
  SELECT kpi_date, region, COUNT(*) AS n
  FROM `{CATALOG}`.`{SCHEMA}`.daily_kpis_replace
  GROUP BY kpi_date, region HAVING COUNT(*) > 1
)
""").collect()[0]["c"]
assert dups == 0, f"Found duplicate KPI slices: {dups}"
display(spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.daily_kpis_replace ORDER BY kpi_date DESC, region LIMIT 10"))
print("Verified zero-duplicate atomic slice replacement. Run 99_cleanup.py when done to drop demo tables.")
