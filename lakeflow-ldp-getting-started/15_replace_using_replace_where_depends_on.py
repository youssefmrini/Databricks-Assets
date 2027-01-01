# Databricks notebook source
# DBTITLE 1,15 — REPLACE USING / REPLACE WHERE Flows, DEPENDS ON Ordering & Selective-Null AUTO CDC
# MAGIC %md
# MAGIC # 15 · Idempotent Key-Based Upserts & Partition Rebuilds (`REPLACE USING`, `REPLACE WHERE`, `DEPENDS ON`, Selective-Null AUTO CDC)
# MAGIC
# MAGIC **Real use case: Idempotent Key-Based Upserts & Partition Rebuilds.** A nightly correction feed re-sends orders that were already loaded, and a regional backfill rewrites one partition. Re-running either job must produce the same table, with no duplicates and no double counting.
# MAGIC
# MAGIC **Why It's Useful:**
# MAGIC - **`REPLACE USING (keys) SEQUENCE BY col`**: an insert flow that replaces the existing row with the same key, keeping the latest by sequence. Syntax: `CREATE FLOW ... AS INSERT INTO ... BY NAME REPLACE USING (keys) SEQUENCE BY col`.
# MAGIC - **`REPLACE WHERE`**: an insert flow that overwrites only the rows matching a predicate, so one partition can be rebuilt without touching the rest.
# MAGIC - **`DEPENDS ON`**: orders flows inside one pipeline, so a correction flow runs only after the base load it corrects.
# MAGIC - **Selective-null AUTO CDC**: `ignore_null_updates=True` keeps existing column values when an update arrives with NULL for that column.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Flows: REPLACE USING and REPLACE WHERE](https://docs.databricks.com/aws/en/ldp/flows)
# MAGIC - [AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc)
# MAGIC - [Delta replaceWhere](https://docs.databricks.com/aws/en/delta/selective-overwrite)
# MAGIC
# MAGIC **Scope note:** `REPLACE USING` and `DEPENDS ON` only execute inside a pipeline. This notebook checks the SQL syntax with `CREATE FLOW` (a syntax-valid statement returns a pipeline-required message) and demonstrates the same semantics live with Delta `MERGE` and `replaceWhere`.

# COMMAND ----------

import ast
import re

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

SCHEMA_FQ = f"`{CATALOG}`.`{SCHEMA}`"
SILVER_FQ = f"{SCHEMA_FQ}.orders_silver_clean"
SCD2_FQ = f"{SCHEMA_FQ}.customers_scd2_history"
VERIFY_FQ = f"{SCHEMA_FQ}.replace_flow_verification"
TARGET_FQ = f"{SCHEMA_FQ}.replace_flow_orders_demo"
PART_FQ = f"{SCHEMA_FQ}.replace_where_partition_demo"

results = []  # (check, expected, observed, status)

# COMMAND ----------

# Step 1: Check the REPLACE USING and DEPENDS ON syntax (pipeline-only semantics)
flow_sql = {
    "replace_using": f"""
        CREATE FLOW orders_correction_flow AS
        INSERT INTO {TARGET_FQ} BY NAME
        REPLACE USING (order_id)
        SEQUENCE BY order_ts
        SELECT * FROM {SILVER_FQ}
    """,
    "depends_on": f"""
        CREATE FLOW orders_correction_after_base
        DEPENDS ON (orders_base_flow)
        AS INSERT INTO {TARGET_FQ} BY NAME
        SELECT * FROM {SILVER_FQ}
    """,
}
for name, sql in flow_sql.items():
    try:
        msg = spark.sql(sql).collect()[0][0]
        status = "syntax OK: " + msg[:110]
    except Exception as exc:
        status = "ERROR: " + str(exc)[:160]
    results.append((f"create_flow_{name}", "syntax valid", status[:200], "OK" if "syntax OK" in status else "CHECK"))
    print(name, "->", status[:200])

# COMMAND ----------

# Step 2: Live keyed upsert. A correction batch re-sends one order with a newer sequence and one unchanged order.
spark.sql(f"DROP TABLE IF EXISTS {TARGET_FQ}")
spark.createDataFrame([
    ("O-101", "us", 420.0, "2026-12-01T10:00:00Z"),
    ("O-102", "eu", 890.0, "2026-12-01T10:05:00Z"),
], ["order_id", "region", "amount_usd", "order_ts"]).write.format("delta").saveAsTable(TARGET_FQ)

corrections = spark.createDataFrame([
    ("O-101", "us", 455.0, "2026-12-01T10:30:00Z"),  # corrected amount, newer sequence
    ("O-103", "us", 25.0, "2026-12-01T10:31:00Z"),   # new order
], ["order_id", "region", "amount_usd", "order_ts"])

# Keep the latest row per key (SEQUENCE BY order_ts), then MERGE: REPLACE USING semantics
latest = corrections.withColumn(
    "rn", F.row_number().over(Window.partitionBy("order_id").orderBy(F.col("order_ts").desc()))
).filter("rn = 1").drop("rn")
latest.createOrReplaceTempView("corrections_latest")
spark.sql(f"""
MERGE INTO {TARGET_FQ} t
USING corrections_latest s
ON t.order_id = s.order_id
WHEN MATCHED AND s.order_ts > t.order_ts THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# Re-run the same batch: result must be identical (idempotent)
spark.sql(f"""
MERGE INTO {TARGET_FQ} t
USING corrections_latest s
ON t.order_id = s.order_id
WHEN MATCHED AND s.order_ts > t.order_ts THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

keyed = spark.table(TARGET_FQ)
display(keyed.orderBy("order_id"))
assert keyed.count() == 3, "Upsert should yield three distinct orders"
assert keyed.filter("order_id = 'O-101' AND amount_usd = 455.0").count() == 1, "Newer sequence should win"
results.append(("replace_using_upsert_idempotent", 3, keyed.count(), "OK"))
print("Keyed upsert is idempotent: re-running the batch changed nothing.")

# COMMAND ----------

# Step 3: REPLACE WHERE partition rebuild. Only the 'us' partition is rewritten.
spark.sql(f"DROP TABLE IF EXISTS {PART_FQ}")
spark.createDataFrame([
    ("us", "O-201", 100.0), ("us", "O-202", 200.0), ("eu", "O-301", 300.0),
], ["region", "order_id", "amount_usd"]).write.format("delta").partitionBy("region").saveAsTable(PART_FQ)

rebuilt_us = spark.createDataFrame([("us", "O-201", 120.0), ("us", "O-203", 75.0)], ["region", "order_id", "amount_usd"])
rebuilt_us.write.format("delta").mode("overwrite").option("replaceWhere", "region = 'us'").saveAsTable(PART_FQ)
rebuilt_us_again = spark.createDataFrame([("us", "O-201", 120.0), ("us", "O-203", 75.0)], ["region", "order_id", "amount_usd"])
rebuilt_us_again.write.format("delta").mode("overwrite").option("replaceWhere", "region = 'us'").saveAsTable(PART_FQ)

part = spark.table(PART_FQ)
display(part.orderBy("region", "order_id"))
assert part.filter("region = 'us'").count() == 2, "us partition rebuilt idempotently"
assert part.filter("region = 'eu'").count() == 1, "eu partition untouched"
us_count = part.filter("region = 'us'").count()
eu_count = part.filter("region = 'eu'").count()
results.append(("replace_where_partition_rebuild", "us=2, eu=1", f"us={us_count}, eu={eu_count}", "OK"))
print("REPLACE WHERE rebuilt the us partition and left eu untouched.")

# COMMAND ----------

# Step 4: Verify SCD2 __START_AT / __END_AT on the live customers_scd2_history (AUTO CDC output)
scd2 = spark.table(SCD2_FQ)
print("SCD2 columns:", [c for c in scd2.columns if c.startswith("__")])
assert "__START_AT" in scd2.columns and "__END_AT" in scd2.columns, "AUTO CDC SCD2 must expose __START_AT / __END_AT"
display(scd2.orderBy("customer_id", "__START_AT"))

multi_versions = scd2.filter("customer_id = 'C-01'").count()
open_versions = scd2.groupBy("customer_id").agg(F.sum(F.when(F.col("__END_AT").isNull(), 1).otherwise(0)).alias("open")) \
    .filter("open > 1").count()
assert multi_versions >= 2, "C-01 should have at least two SCD2 versions (out-of-order updates resolved)"
assert open_versions == 0, "Each key must have at most one open (current) version"
results.append(("scd2_versions_c01", ">=2", multi_versions, "OK"))
results.append(("scd2_single_open_version", "0 keys with >1 open", open_versions, "OK"))
print(f"SCD2 check passed: C-01 has {multi_versions} versions, no key has more than one open version.")

# COMMAND ----------

# Step 5: Selective-null AUTO CDC template (ignore_null_updates), validated with ast
SELECTIVE_NULL_TEMPLATE = '''
from pyspark import pipelines as dp
from pyspark.sql import functions as F

dp.create_streaming_table(name="customers_selective_current")
dp.create_auto_cdc_flow(
    target="customers_selective_current",
    source="customers_cdc_bronze",
    keys=["customer_id"],
    sequence_by=F.col("sequence_num"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_num"],
    stored_as_scd_type="1",
    ignore_null_updates=True,
)
'''
ast.parse(SELECTIVE_NULL_TEMPLATE)
results.append(("auto_cdc_selective_null_template", "syntax valid", "ast.parse OK", "OK"))
print("Selective-null AUTO CDC template: syntax OK")

# COMMAND ----------

# Step 6: Persist the verification table
verify_df = spark.createDataFrame(
    [(c, str(e), str(o), s) for c, e, o, s in results],
    ["check_name", "expected", "observed", "status"],
).withColumn("verified_at", F.current_timestamp())
verify_df.write.format("delta").mode("overwrite").saveAsTable(VERIFY_FQ)
display(spark.table(VERIFY_FQ))
assert spark.table(VERIFY_FQ).filter("status != 'OK'").count() == 0, "All checks should be OK"
print("replace_flow_verification written cleanly!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - **`REPLACE USING (keys) SEQUENCE BY col`** makes a re-sent batch idempotent: the newest row per key wins, and replays cannot create duplicates.
# MAGIC - **`REPLACE WHERE`** rebuilds one partition atomically and leaves the others alone, so a backfill never needs a full refresh.
# MAGIC - **`DEPENDS ON`** enforces order between flows in one pipeline (for example, a correction after the base load).
# MAGIC - **Selective-null AUTO CDC** (`ignore_null_updates=True`) keeps good values when an update carries NULL for a column.
# MAGIC - **Check SCD2 outputs**: `__START_AT` / `__END_AT` define the validity window; each key should have at most one open version.
