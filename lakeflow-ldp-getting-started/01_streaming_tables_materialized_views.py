# Databricks notebook source
# DBTITLE 1,01 — LDP Streaming Tables, Materialized Views & Temporary Views (Python dp & SQL)
# MAGIC %md
# MAGIC # 01 · Streaming Tables, Materialized Views & Temporary Views (`pyspark.pipelines` & SQL)
# MAGIC
# MAGIC **Why It's Useful:** Replace separate streaming ingestion scripts and full-recompute batch ETL jobs with one declarative pipeline. **Streaming Tables (`@dp.table`)** ingest append-only sources exactly once via Auto Loader, **Temporary Views (`@dp.temporary_view`)** organize intermediate logic without persisting extra storage, and **Materialized Views (`@dp.materialized_view`)** refresh **incrementally on Serverless compute** across Delta Lake (and UC managed Apache Iceberg).
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Lakeflow Spark Declarative Pipelines Concepts](https://docs.databricks.com/aws/en/ldp/concepts)
# MAGIC - [Python Developer Reference (`pyspark.pipelines`)](https://docs.databricks.com/aws/en/ldp/developer/python-dev)
# MAGIC - [Incremental Refresh for Materialized Views](https://docs.databricks.com/aws/en/ldp/incremental-refresh)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Inspect materialized outputs created by `transformations/ldp_all_features_pipeline.py`
display(spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.orders_bronze_st ORDER BY order_id"))
display(spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.orders_gold_by_region_mv ORDER BY total_revenue_usd DESC"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Declarative Python (`from pyspark import pipelines as dp`) vs SQL Side-by-Side
# MAGIC ```python
# MAGIC from pyspark import pipelines as dp
# MAGIC
# MAGIC @dp.table(name="orders_bronze_st", cluster_by=["region"])
# MAGIC def orders_bronze_st():
# MAGIC     return (
# MAGIC         spark.readStream.format("cloudFiles")
# MAGIC         .option("cloudFiles.format", "json")
# MAGIC         .load("/Volumes/youssef_demo/lakeflow_ldp_getting_started/raw_landing/orders")
# MAGIC     )
# MAGIC
# MAGIC @dp.materialized_view(name="orders_gold_by_region_mv", refresh_policy="incremental_strict")
# MAGIC def orders_gold_by_region_mv():
# MAGIC     return spark.read.table("orders_bronze_st").groupBy("region").sum("amount_usd")
# MAGIC ```
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE orders_bronze_sql
# MAGIC AS SELECT * FROM STREAM read_files(
# MAGIC   '/Volumes/youssef_demo/lakeflow_ldp_getting_started/raw_landing/orders',
# MAGIC   format => 'json'
# MAGIC );
# MAGIC
# MAGIC CREATE OR REFRESH MATERIALIZED VIEW orders_gold_sql
# MAGIC CLUSTER BY AUTO
# MAGIC AS SELECT region, COUNT(*) AS order_count, ROUND(SUM(amount_usd), 2) AS revenue_usd
# MAGIC FROM orders_bronze_sql
# MAGIC GROUP BY region;
# MAGIC ```
