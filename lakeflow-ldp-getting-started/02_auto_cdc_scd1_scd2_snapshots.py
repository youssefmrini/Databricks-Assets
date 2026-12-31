# Databricks notebook source
# DBTITLE 1,02 — AUTO CDC (SCD Type 1 & Type 2) & AUTO CDC FROM SNAPSHOT
# MAGIC %md
# MAGIC # 02 · `AUTO CDC` (SCD Type 1 & Type 2) & `AUTO CDC FROM SNAPSHOT`
# MAGIC
# MAGIC **Why It's Useful:** Eliminate hand-written `MERGE INTO` boilerplate, out-of-order late-event bugs, and manual `__START_AT`/`__END_AT` window math. `dp.create_auto_cdc_flow` orders incoming changes by `sequence_by`, applies soft deletes via `apply_as_deletes`, and maintains both **SCD Type 1** (latest active state) and **SCD Type 2** (full historical audit trail) declaratively.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [The AUTO CDC APIs in Lakeflow Pipelines](https://docs.databricks.com/aws/en/ldp/cdc)
# MAGIC - [Python `create_auto_cdc_flow` Reference](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

print("=== Raw CDC Input (note sequence_num=4 arrived AFTER sequence_num=5!) ===")
display(spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.customers_cdc_bronze ORDER BY sequence_num"))

print("=== SCD Type 1 Output (Alice resolves to London/Enterprise from seq=5; Bob deleted at seq=6) ===")
scd1 = spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.customers_scd1_current ORDER BY customer_id")
display(scd1)
assert scd1.filter("customer_id = 'C-01' AND city = 'London' AND tier = 'Enterprise'").count() == 1
assert scd1.filter("customer_id = 'C-02'").count() == 0

print("=== SCD Type 2 Output (Full __START_AT / __END_AT Audit History) ===")
scd2 = spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.customers_scd2_history ORDER BY customer_id, __START_AT")
display(scd2)
assert scd2.filter("customer_id = 'C-01'").count() >= 2
print("Verified AUTO CDC out-of-order sequencing, deletes, SCD1 & SCD2 cleanly!")
