# Databricks notebook source
# MAGIC %md
# MAGIC # Generate repeatable shop orders
# MAGIC Each 100-order batch includes an unknown product and a NULL quantity. The inner join drops the unknown product; SUM ignores the NULL amount. Bronze receives 100 rows, priced receives 99, and revenue is 7,250.

# COMMAND ----------

# MAGIC %run ./00_setup

# COMMAND ----------

import re
from pyspark.sql import functions as fn

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "ldp_streaming_tables_materialized_views")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
if not all(re.fullmatch(r"\w+", value) for value in (catalog, schema)):
    raise ValueError("Use plain catalog and schema names")
schema_info = spark.sql("DESCRIBE SCHEMA EXTENDED IDENTIFIER(:namespace)", {"namespace": f"{catalog}.{schema}"})
properties = next((row[1] for row in schema_info.toLocalIterator() if row[0] == "Properties"), "")
if "(demo,ldp-streaming-tables-materialized-views)" not in properties:
    raise ValueError("Refusing to reset a schema not owned by this demo")
spark.sql("USE CATALOG IDENTIFIER(:catalog)", {"catalog": catalog})
spark.sql("USE SCHEMA IDENTIFIER(:schema)", {"schema": schema})
landing_path = f"/Volumes/{catalog}/{schema}/landing"
order_schema = "order_id BIGINT, product_id BIGINT, quantity BIGINT"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset files without replacing the dimension's identity
# MAGIC Remove every landing entry so later runs cannot inherit old batches. Keep the Delta table identity while resetting its rows. The setup notebook above creates the owned schema if needed.

# COMMAND ----------

for entry in dbutils.fs.ls(landing_path):
    dbutils.fs.rm(entry.path, True)
spark.sql("""
    INSERT OVERWRITE products
    SELECT id + 1 AS product_id,
           CASE WHEN id < 2 THEN 'goods' ELSE 'supplies' END AS category,
           CAST((id + 1) * 10 AS DECIMAL(10,2)) AS price
    FROM range(4)
""")
display(spark.table("products").orderBy("product_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Land one immutable batch at a time
# MAGIC Use the batch label from the folder path for provenance, not Spark's part-file name. Batch numbers other than one or two and existing paths are rejected. Processed files stay immutable.

# COMMAND ----------

def land_batch(batch_number):
    """Write deterministic batch one or two to a new landing folder."""
    if type(batch_number) is not int or batch_number not in (1, 2):
        raise ValueError("Batch must be integer 1 or 2")
    batch = spark.range(100).select(
        (fn.lit(batch_number * 100) + fn.col("id")).alias("order_id"),
        fn.when(fn.col("id") == 98, 99).otherwise(
            fn.pmod(fn.col("id"), fn.lit(4)) + 1
        ).cast("long").alias("product_id"),
        fn.when(fn.col("id") == 99, fn.lit(None)).otherwise(
            fn.pmod(fn.col("id"), fn.lit(4)) + 1
        ).cast("long").alias("quantity"),
    )
    batch.coalesce(1).write.mode("error").json(f"{landing_path}/batch_{batch_number}")
    display(batch.orderBy("order_id"))

land_batch(1)
