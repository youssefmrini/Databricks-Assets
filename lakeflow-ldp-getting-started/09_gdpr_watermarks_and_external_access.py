# Databricks notebook source
# DBTITLE 1,09 — GDPR Deletes (skipChangeCommits + auto_ttl + REORG PURGE), Watermarks & External Access
# MAGIC %md
# MAGIC # 09 · GDPR Deletes (`skipChangeCommits` + `auto_ttl`), Stateful Watermarks & External Delta/Iceberg Access
# MAGIC
# MAGIC **Why It's Useful:**
# MAGIC - **GDPR Compliance**: Delete user rows from Bronze & Silver streaming tables safely using `DELETE` / `MERGE ... WHEN MATCHED THEN DELETE`, `.option("skipChangeCommits", "true")` on downstream streaming reads, `auto_ttl`, `REORG TABLE ... APPLY (PURGE)`, and `VACUUM`.
# MAGIC - **Stateful Watermarks**: Bound streaming state cleanly with `withWatermark("event_ts", "3 minutes")`, `dropDuplicatesWithinWatermark`, and windowed aggregations.
# MAGIC - **External Access**: Read Lakeflow Streaming Tables & Materialized Views from external Delta Lake 4.0+ and Apache Iceberg V3 clients via Unity Catalog REST APIs, Iceberg REST Catalog, or Compatibility Mode.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Delete records from Delta Lake tables (GDPR)](https://docs.databricks.com/aws/en/ldp/gdpr)
# MAGIC - [Optimize stateful processing with watermarks](https://docs.databricks.com/aws/en/ldp/stateful-processing)
# MAGIC - [Access Lakeflow pipeline datasets using external systems](https://docs.databricks.com/aws/en/ldp/external-access)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Demonstrate GDPR targeted DELETE + REORG APPLY (PURGE) on a demo user table
users_fq = f"`{CATALOG}`.`{SCHEMA}`.gdpr_users_demo"
spark.createDataFrame([
    (1, "user-001", "eu"),
    (5, "user-005-erasure-request", "eu"),
    (9, "user-009", "us"),
], ["user_id", "handle", "region"]).write.format("delta").mode("overwrite").saveAsTable(users_fq)

# Step 1: Targeted GDPR DELETE
spark.sql(f"DELETE FROM {users_fq} WHERE user_id = 5")
# Step 2: Physical purge of soft-deleted deletion vector rows
spark.sql(f"REORG TABLE {users_fq} APPLY (PURGE)")

remaining = spark.table(users_fq).orderBy("user_id")
display(remaining)
assert remaining.filter("user_id = 5").count() == 0
assert remaining.count() == 2
print("Verified GDPR DELETE + REORG TABLE APPLY (PURGE) cleanly!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stateful Watermark + GDPR Streaming Read Pattern
# MAGIC ```python
# MAGIC from pyspark import pipelines as dp
# MAGIC from pyspark.sql import functions as F
# MAGIC
# MAGIC @dp.table(name="clicks_deduped")
# MAGIC def clicks_deduped():
# MAGIC     return (
# MAGIC         spark.readStream
# MAGIC         .option("skipChangeCommits", "true")
# MAGIC         .table("clicks_bronze")
# MAGIC         .withWatermark("click_timestamp", "3 minutes")
# MAGIC         .dropDuplicatesWithinWatermark(["user_id", "click_ad_id"])
# MAGIC     )
# MAGIC ```
