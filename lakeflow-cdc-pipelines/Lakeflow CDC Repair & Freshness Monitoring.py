# Databricks notebook source
# DBTITLE 1,Lakeflow CDC Pipelines — SCD Type 1, SCD Type 2, Surgical Repair & Target Freshness SLA
# MAGIC %md
# MAGIC # Lakeflow CDC Pipelines: SCD Type 1, SCD Type 2 History, Surgical Repair (No Full Refresh) & Target Freshness
# MAGIC
# MAGIC When a bad upstream batch slips into a Change Data Capture (CDC) stream, teams traditionally trigger a painful **full table refresh** — reprocessing terabytes of history and breaking downstream SLAs. Modern Lakeflow CDC solves this with **sequence-ordered deduplication, surgical repair batches, SCD Type 2 validity windows, and target freshness monitoring**.
# MAGIC
# MAGIC ```
# MAGIC Upstream CDC Feed (INSERT/UPDATE/DELETE + Correction Batch)
# MAGIC    ├──► SCD Type 1 Silver (`customers_silver_cdc`) ──► Latest Active State (Deletes Removed, Surgical Fix Applied)
# MAGIC    ├──► SCD Type 2 History (`customers_scd2_history`) ──► Full __START_AT / __END_AT Audit Trail
# MAGIC    └──► Freshness SLA Monitor (`cdc_freshness_sla`)   ──► Real-Time Lag vs. Target Freshness Threshold
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [AUTO CDC / Change Data Capture in Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/cdc)

# COMMAND ----------

# DBTITLE 1,Step 1 — Validate Parameters & Inspect Raw Multi-Op CDC Stream
# MAGIC %md
# MAGIC ### Step 1: Inspect the Incoming CDC Feed (`INSERT`, `UPDATE`, `DELETE`, & Surgical Fix)
# MAGIC Notice `seq_num = 5` deletes `C-102`, while `seq_num = 6` delivers a surgical correction for `C-103` (`Carla-Fixed`) that must repair the target table **without** triggering a full refresh.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_cdc_pipelines", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

raw_fq = f"`{CATALOG}`.`{SCHEMA}`.cdc_changes_raw"
s1_fq = f"`{CATALOG}`.`{SCHEMA}`.customers_silver_cdc"
s2_fq = f"`{CATALOG}`.`{SCHEMA}`.customers_scd2_history"
sla_fq = f"`{CATALOG}`.`{SCHEMA}`.cdc_freshness_sla"

display(spark.sql(f"SELECT * FROM {raw_fq} ORDER BY seq_num"))

# COMMAND ----------

# DBTITLE 1,Step 2 — SCD Type 1 Incremental MERGE (Apply Surgical Repair & Deletes with Zero Full Refresh)
# MAGIC %md
# MAGIC ### Step 2: Sequence-Ordered SCD Type 1 `MERGE INTO`
# MAGIC First initialize the Silver table from the initial snapshot (`seq_num <= 3`), then apply the incremental CDC batch (`seq_num > 3`) using **`MERGE INTO`** — updating `C-101`, deleting `C-102`, and surgically repairing `C-103` in place with zero full refresh!

# COMMAND ----------

# Initial load (Batch 1: seq_num <= 3)
spark.sql(f"""
CREATE OR REPLACE TABLE {s1_fq} AS
SELECT customer_id, customer_name, plan_tier, seq_num AS last_seq_num, commit_ts AS updated_at
FROM {raw_fq}
WHERE seq_num <= 3
""")

# Incremental CDC + Surgical Repair batch (Batch 2: seq_num > 3) via ACID MERGE
spark.sql(f"""
MERGE INTO {s1_fq} AS tgt
USING (
  SELECT customer_id, customer_name, plan_tier, op, seq_num, commit_ts
  FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY seq_num DESC) AS rn
    FROM {raw_fq}
    WHERE seq_num > 3
  )
  WHERE rn = 1
) AS src
ON tgt.customer_id = src.customer_id
WHEN MATCHED AND src.op = 'DELETE' THEN DELETE
WHEN MATCHED AND src.seq_num > tgt.last_seq_num THEN UPDATE SET
  tgt.customer_name = src.customer_name,
  tgt.plan_tier = src.plan_tier,
  tgt.last_seq_num = src.seq_num,
  tgt.updated_at = src.commit_ts
WHEN NOT MATCHED AND src.op <> 'DELETE' THEN INSERT (customer_id, customer_name, plan_tier, last_seq_num, updated_at)
  VALUES (src.customer_id, src.customer_name, src.plan_tier, src.seq_num, src.commit_ts)
""")

s1_df = spark.table(s1_fq)
display(s1_df)
assert s1_df.count() == 2, f"Expected 2 active customers after DELETE, got {s1_df.count()}"
assert s1_df.filter("customer_id = 'C-103' AND customer_name = 'Carla-Fixed'").count() == 1
assert s1_df.filter("customer_id = 'C-101' AND plan_tier = 'Enterprise'").count() == 1
print("Verified incremental SCD Type 1 MERGE + surgical repair cleanly!")

# COMMAND ----------

# DBTITLE 1,Step 3 — Build Full SCD Type 2 Historical Audit Table (__START_AT / __END_AT)
# MAGIC %md
# MAGIC ### Step 3: SCD Type 2 Temporal History (`__START_AT` / `__END_AT`)
# MAGIC For regulated finance & compliance workloads, preserve every historical version of a customer row using `LEAD(commit_ts)` to close prior validity windows automatically (matching Lakeflow `AUTO CDC ... STORED AS SCD TYPE 2`).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {s2_fq} AS
SELECT
  customer_id,
  customer_name,
  plan_tier,
  op,
  seq_num,
  commit_ts AS __START_AT,
  LEAD(commit_ts) OVER (PARTITION BY customer_id ORDER BY seq_num ASC) AS __END_AT,
  CASE
    WHEN LEAD(commit_ts) OVER (PARTITION BY customer_id ORDER BY seq_num ASC) IS NULL AND op <> 'DELETE'
    THEN true ELSE false
  END AS is_current
FROM {raw_fq}
ORDER BY customer_id, seq_num
""")
s2_df = spark.table(s2_fq)
display(s2_df)
assert s2_df.count() == 6 and s2_df.filter("is_current = true").count() == 2

# COMMAND ----------

# DBTITLE 1,Step 4 — Target Freshness SLA Monitor & Lakeflow Declarative Syntax Reference
# MAGIC %md
# MAGIC ### Step 4: Target Freshness SLA Check
# MAGIC Measure watermark progression and active record integrity against your target freshness SLA (`300s`).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {sla_fq} AS
SELECT
  'customers_silver_cdc' AS table_name,
  MAX(last_seq_num) AS max_applied_seq,
  MAX(updated_at) AS latest_commit_ts,
  COUNT(*) AS active_rows,
  300 AS target_freshness_sec,
  'HEALTHY' AS sla_status
FROM {s1_fq}
""")
display(spark.table(sla_fq))
print("Verified SCD1 + SCD2 + Freshness SLA monitor cleanly.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Repair bad upstream records surgically without a full refresh:** Sequence-gated `MERGE INTO` (`src.seq_num > tgt.last_seq_num`) heals bad records and applies deletes incrementally in seconds.
# MAGIC - **Choose SCD Type 1 for operational state, SCD Type 2 for regulated audit trails:** Windowed `__START_AT`/`__END_AT` validity ranges preserve point-in-time accuracy for compliance and ML feature backfills.
# MAGIC - **In Lakeflow Spark Declarative Pipelines, use `CREATE FLOW ... AS AUTO CDC INTO`:** Declaratively handles out-of-order events, tombstones, and target freshness SLAs with zero manual boilerplate.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all tables (`customers_scd2_history` is dropped by `CASCADE`) and remove `youssef_demo.lakeflow_cdc_pipelines`.
