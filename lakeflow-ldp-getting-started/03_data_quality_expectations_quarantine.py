# Databricks notebook source
# DBTITLE 1,03 — Data Quality Expectations (WARN, DROP, FAIL) & Quarantine Pattern
# MAGIC %md
# MAGIC # 03 · Data Quality Expectations (`WARN`, `DROP`, `FAIL`) & Quarantine Pattern
# MAGIC
# MAGIC **Why It's Useful:** Declare SQL boolean quality constraints directly on your datasets (`@dp.expect`, `@dp.expect_or_drop`, `@dp.expect_or_fail`, `@dp.expect_all_or_drop`). Pair a clean Silver table with a companion **Quarantine Streaming Table** so bad rows never pollute Gold dashboards AND never vanish silently.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Manage data quality with pipeline expectations](https://docs.databricks.com/aws/en/ldp/expectations)
# MAGIC - [Python Expectations Reference](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-expectations)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

clean_df = spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.orders_silver_clean ORDER BY order_id")
quar_df = spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.orders_silver_quarantine ORDER BY order_id")

print(f"Clean valid orders: {clean_df.count()} | Quarantined invalid orders: {quar_df.count()}")
display(clean_df)
display(quar_df)
assert clean_df.count() == 4, f"Expected 4 clean orders, got {clean_df.count()}"
assert quar_df.count() == 2, f"Expected 2 quarantined orders, got {quar_df.count()}"
print("Verified Expectations (@dp.expect_all_or_drop) + Quarantine split cleanly!")
