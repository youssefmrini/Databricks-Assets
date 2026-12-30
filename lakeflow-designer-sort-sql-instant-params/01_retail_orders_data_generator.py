# Databricks notebook source
# DBTITLE 1,01 — Synthetic Retail Orders Generator (Lakeflow Designer Showcase)
# MAGIC %md
# MAGIC ## 01 — Generate Synthetic Retail Orders for Lakeflow Designer Sort SQL & Instant Parameters
# MAGIC Creates a realistic synthetic Delta table (`raw_orders`) with varied customer name lengths, regions, tiers, and order amounts to showcase **SQL expression sorting (`length(customer_name)`)**, **All N Columns deterministic sorting**, and **instant parameterized transforms**.
# MAGIC
# MAGIC - **100% synthetic data** (zero real customer PII)
# MAGIC - **Idempotent:** safe to re-run at any time on Databricks Serverless compute

# COMMAND ----------

# DBTITLE 1,1. Configure parameters
dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_designer_sort_sql_instant_params", "Schema Name")
dbutils.widgets.text("managed_location", "", "Optional Managed Location URI (blank = workspace default)")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
MANAGED_LOCATION = dbutils.widgets.get("managed_location").strip()

print(f"Catalog: {CATALOG} | Schema: {SCHEMA}")

# COMMAND ----------

# DBTITLE 1,2. Ensure Unity Catalog catalog & schema exist
try:
    if MANAGED_LOCATION:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}` MANAGED LOCATION '{MANAGED_LOCATION}'")
    else:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")
except Exception as ex:
    spark.sql(f"DESCRIBE CATALOG `{CATALOG}`")
    print(f"Using existing catalog `{CATALOG}` ({ex.__class__.__name__})")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
print(f"Verified schema: {CATALOG}.{SCHEMA}")

# COMMAND ----------

# DBTITLE 1,3. Write synthetic retail orders Delta table
from datetime import datetime, timedelta, timezone
from pyspark.sql import Row
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_name", StringType(), False),
    StructField("region", StringType(), False),
    StructField("tier", StringType(), False),
    StructField("order_amount", DoubleType(), False),
    StructField("order_ts", TimestampType(), False),
])

base_ts = datetime(2026, 12, 29, 8, 0, 0, tzinfo=timezone.utc)
rows = [
    Row("ORD-101", "Ava", "EMEA", "Enterprise", 420.0, base_ts + timedelta(minutes=1)),
    Row("ORD-102", "Alexandria", "EMEA", "Enterprise", 890.5, base_ts + timedelta(minutes=2)),
    Row("ORD-103", "Liam", "EMEA", "Growth", 75.0, base_ts + timedelta(minutes=3)),
    Row("ORD-104", "Maximilian", "EMEA", "Enterprise", 1250.0, base_ts + timedelta(minutes=4)),
    Row("ORD-105", "Nora", "NA", "Enterprise", 640.0, base_ts + timedelta(minutes=5)),
    Row("ORD-106", "Christopher", "EMEA", "Growth", 310.0, base_ts + timedelta(minutes=6)),
    Row("ORD-107", "Zoe", "APAC", "Starter", 195.0, base_ts + timedelta(minutes=7)),
    Row("ORD-108", "Sebastian", "EMEA", "Enterprise", 540.0, base_ts + timedelta(minutes=8)),
    Row("ORD-109", "Mia", "NA", "Growth", 95.0, base_ts + timedelta(minutes=9)),
    Row("ORD-110", "Valentina", "EMEA", "Starter", 230.0, base_ts + timedelta(minutes=10)),
]

df = spark.createDataFrame(rows, schema=schema)
df.write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.raw_orders")

count = spark.table(f"`{CATALOG}`.`{SCHEMA}`.raw_orders").count()
print(f"Populated {count} synthetic orders in `{CATALOG}`.`{SCHEMA}`.raw_orders")
display(spark.table(f"`{CATALOG}`.`{SCHEMA}`.raw_orders"))
