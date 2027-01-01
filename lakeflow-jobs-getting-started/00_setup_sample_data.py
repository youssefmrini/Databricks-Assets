# Databricks notebook source
# DBTITLE 1,00 — Setup Sample Data for Lakeflow Jobs Getting-Started Series
# MAGIC %md
# MAGIC # 00 · Setup Sample Data (`youssef_demo.lakeflow_jobs_getting_started`)
# MAGIC
# MAGIC Creates a realistic **multi-region e-commerce orders** dataset (`us`, `eu`, `apac`), a **Unity Catalog Volume** for File Arrival trigger demos, and **Lakeflow Job telemetry** records so every feature notebook (`01` through `05`) runs end-to-end with zero external dependencies.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Lakeflow Jobs Overview](https://docs.databricks.com/aws/en/jobs/)
# MAGIC - [Unity Catalog Volumes](https://docs.databricks.com/aws/en/volumes/)

# COMMAND ----------

import json
import re
from datetime import datetime, timedelta, timezone

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
dbutils.widgets.dropdown("seed_volume", "true", ["true", "false"], "Seed Landing UC Volume?")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
SEED_VOLUME = dbutils.widgets.get("seed_volume").strip()
if SEED_VOLUME not in {"true", "false"}:
    raise ValueError(f"Invalid seed_volume: {SEED_VOLUME}; expected true or false")
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}: {v}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
if SEED_VOLUME == "true":
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.landing_orders")

# COMMAND ----------

# DBTITLE 1,Generate Multi-Region E-Commerce Orders (Bronze Delta Table)
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

base_ts = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
regions = ["us", "eu", "apac"]
products = [
    ("SKU-101", "Serverless Compute Pack", 249.0),
    ("SKU-202", "Lakehouse Analytics Suite", 499.0),
    ("SKU-303", "Real-Time Streaming Tier", 349.0),
    ("SKU-404", "Unity Governance Module", 199.0),
]

rows = []
for i in range(1, 181):
    reg = regions[i % len(regions)]
    sku, pname, price = products[i % len(products)]
    qty = (i % 4) + 1
    # Inject 3 intentionally malformed rows (negative amount) in apac to demonstrate If/else quality gating
    amount = -50.0 if (reg == "apac" and i in (14, 44, 74)) else round(price * qty, 2)
    rows.append((
        f"ORD-{10000 + i}",
        reg,
        sku,
        pname,
        qty,
        amount,
        "PAID" if amount > 0 else "INVALID",
        base_ts + timedelta(hours=i),
    ))

schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("region", StringType(), False),
    StructField("sku", StringType(), False),
    StructField("product_name", StringType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("amount_usd", DoubleType(), False),
    StructField("order_status", StringType(), False),
    StructField("order_ts", TimestampType(), False),
])

orders_fq = f"`{CATALOG}`.`{SCHEMA}`.raw_orders"
df_orders = spark.createDataFrame(rows, schema=schema)
df_orders.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(orders_fq)
print(f"Created {orders_fq} with {df_orders.count()} rows across {regions}.")
display(spark.sql(f"SELECT region, COUNT(*) AS orders, ROUND(SUM(amount_usd), 2) AS gross_usd, SUM(CASE WHEN amount_usd <= 0 THEN 1 ELSE 0 END) AS bad_rows FROM {orders_fq} GROUP BY region ORDER BY region"))

# COMMAND ----------

# DBTITLE 1,Seed Landing Volume with Timestamped JSON Files (For File Arrival Trigger Demo)
if SEED_VOLUME == "true":
    vol_path = f"/Volumes/{CATALOG}/{SCHEMA}/landing_orders"
    batch_1 = [
        {"order_id": "ORD-20001", "region": "us", "sku": "SKU-101", "product_name": "Serverless Compute Pack", "quantity": 2, "amount_usd": 498.0, "order_status": "PAID", "order_ts": "2026-12-10T09:15:00Z"},
        {"order_id": "ORD-20002", "region": "eu", "sku": "SKU-202", "product_name": "Lakehouse Analytics Suite", "quantity": 1, "amount_usd": 499.0, "order_status": "PAID", "order_ts": "2026-12-10T09:20:00Z"},
    ]
    batch_2 = [
        {"order_id": "ORD-20003", "region": "apac", "sku": "SKU-303", "product_name": "Real-Time Streaming Tier", "quantity": 3, "amount_usd": 1047.0, "order_status": "PAID", "order_ts": "2026-12-10T10:05:00Z"},
        {"order_id": "ORD-20004", "region": "us", "sku": "SKU-404", "product_name": "Unity Governance Module", "quantity": 2, "amount_usd": 398.0, "order_status": "PAID", "order_ts": "2026-12-10T10:12:00Z"},
    ]
    dbutils.fs.put(f"{vol_path}/orders_batch_001.json", "\n".join(json.dumps(r) for r in batch_1), overwrite=True)
    dbutils.fs.put(f"{vol_path}/orders_batch_002.json", "\n".join(json.dumps(r) for r in batch_2), overwrite=True)
    print(f"Seeded 2 JSON arrival batches into {vol_path}.")
else:
    print("Skipped volume seeding for Delta-only demos.")

# COMMAND ----------

# DBTITLE 1,Generate Realistic Job Run Telemetry (Mirrors system.lakeflow.job_run_timeline)
telemetry_rows = [
    ("job_orders_etl", 9001, "FILE_ARRIVAL", "SUCCEEDED", 14, 4, 118, 6, 1.42, base_ts + timedelta(hours=1)),
    ("job_orders_etl", 9002, "FILE_ARRIVAL", "SUCCEEDED", 11, 0, 105, 5, 1.28, base_ts + timedelta(hours=5)),
    ("job_orders_etl", 9003, "TABLE_UPDATE", "FAILED", 18, 12, 240, 8, 3.15, base_ts + timedelta(hours=9)),
    ("job_orders_etl", 9004, "TABLE_UPDATE", "SUCCEEDED", 10, 2, 112, 5, 1.35, base_ts + timedelta(hours=10)),
    ("job_gold_finance", 9101, "CRON", "SUCCEEDED", 22, 35, 310, 9, 4.80, base_ts + timedelta(hours=2)),
    ("job_gold_finance", 9102, "CRON", "SUCCEEDED", 19, 18, 295, 7, 4.45, base_ts + timedelta(hours=26)),
    ("job_gold_finance", 9103, "CRON", "TIMEDOUT", 24, 40, 900, 11, 9.60, base_ts + timedelta(hours=50)),
    ("job_ml_features", 9201, "CONTINUOUS", "SUCCEEDED", 9, 0, 420, 4, 3.10, base_ts + timedelta(hours=3)),
    ("job_ml_features", 9202, "CONTINUOUS", "FAILED", 12, 0, 185, 6, 1.95, base_ts + timedelta(hours=15)),
    ("job_ml_features", 9203, "CONTINUOUS", "SUCCEEDED", 8, 0, 390, 4, 2.90, base_ts + timedelta(hours=16)),
]
t_schema = StructType([
    StructField("run_name", StringType(), False),
    StructField("run_id", IntegerType(), False),
    StructField("trigger_type", StringType(), False),
    StructField("result_state", StringType(), False),
    StructField("setup_duration_seconds", IntegerType(), False),
    StructField("queue_duration_seconds", IntegerType(), False),
    StructField("execution_duration_seconds", IntegerType(), False),
    StructField("cleanup_duration_seconds", IntegerType(), False),
    StructField("dbus_consumed", DoubleType(), False),
    StructField("period_start_time", TimestampType(), False),
])
tel_fq = f"`{CATALOG}`.`{SCHEMA}`.demo_job_run_timeline"
spark.createDataFrame(telemetry_rows, schema=t_schema).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tel_fq)
print(f"Created {tel_fq} with {len(telemetry_rows)} runs.")
