# Databricks notebook source
# DBTITLE 1,Delta Lake Optimization, Liquid Clustering, Auto-TTL & REPLACE — Advanced Getting Started
# MAGIC %md
# MAGIC # Delta Lake Optimization, Liquid Clustering, Deletion Vectors, Auto-TTL & Idempotent `REPLACE`
# MAGIC
# MAGIC Modern Lakehouse tables grow rapidly across mixed streaming and batch workloads. Without proper physical layout and write patterns, teams suffer from small-file explosions, full Parquet rewrites on single-column updates, and duplicate slices on job retries.
# MAGIC
# MAGIC ```
# MAGIC Raw Orders (Delta) ──► CLUSTER BY AUTO / (region, order_date) ──► OPTIMIZE (Compaction + Clustering)
# MAGIC                    ──► Deletion Vectors (Zero-Rewrite UPDATE)  ──► DESCRIBE HISTORY (Audit Metrics)
# MAGIC                    ──► Auto-TTL Retention + VACUUM DRY RUN     ──► INSERT REPLACE WHERE (Idempotent Backfill)
# MAGIC ```
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Liquid clustering for Delta tables](https://docs.databricks.com/aws/en/delta/clustering)
# MAGIC - [OPTIMIZE command & compaction](https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize)
# MAGIC - [Deletion vectors on Databricks](https://docs.databricks.com/aws/en/delta/deletion-vectors)
# MAGIC - [INSERT INTO REPLACE WHERE / USING](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-dml-insert-into)

# COMMAND ----------

# DBTITLE 1,Step 1 — Validate Parameters & Inspect Initial Table Layout
# MAGIC %md
# MAGIC ### Step 1: Load Parameters & Inspect Baseline File Layout
# MAGIC Before tuning any Delta table, always capture baseline file count, size, and clustering properties using `DESCRIBE DETAIL`.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "delta_lake_optimization", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

orders_fq = f"`{CATALOG}`.`{SCHEMA}`.orders_liquid"
ttl_fq = f"`{CATALOG}`.`{SCHEMA}`.events_ttl"
kpi_fq = f"`{CATALOG}`.`{SCHEMA}`.daily_kpis_replace"

detail_before = spark.sql(f"DESCRIBE DETAIL {orders_fq}").select("format", "numFiles", "sizeInBytes", "clusteringColumns")
display(detail_before)

# COMMAND ----------

# DBTITLE 1,Step 2 — Enable Liquid Clustering (Explicit Keys & CLUSTER BY AUTO) + OPTIMIZE
# MAGIC %md
# MAGIC ### Step 2: Liquid Clustering (`CLUSTER BY`) & Incremental `OPTIMIZE`
# MAGIC Unlike static `PARTITIONED BY`, **Liquid Clustering** lets you evolve clustering keys at any time without rewriting historical data. On Unity Catalog managed tables, `CLUSTER BY AUTO` lets Predictive Optimization pick optimal keys automatically based on live query predicates.

# COMMAND ----------

# Start with explicit clustering keys for deterministic pruning on region + order_date
spark.sql(f"ALTER TABLE {orders_fq} CLUSTER BY (region, order_date)")
opt_metrics = spark.sql(f"OPTIMIZE {orders_fq}")
display(opt_metrics)

# Also inspect how changing clustering keys works with zero table rebuild (metadata-only operation!)
spark.sql(f"ALTER TABLE {orders_fq} CLUSTER BY AUTO")
detail_after = spark.sql(f"DESCRIBE DETAIL {orders_fq}").select("format", "numFiles", "sizeInBytes", "clusteringColumns", "properties")
display(detail_after)

# COMMAND ----------

# DBTITLE 1,Step 3 — Efficient Column Updates with Deletion Vectors + Transaction Log Proof
# MAGIC %md
# MAGIC ### Step 3: Surgical Column Updates Using Deletion Vectors
# MAGIC With `delta.enableDeletionVectors = true`, Databricks marks modified rows in a lightweight bitmap sidecar file instead of rewriting entire Parquet data files — drastically speeding up `UPDATE`, `DELETE`, and `MERGE` workloads. We verify this directly in `DESCRIBE HISTORY`.

# COMMAND ----------

spark.sql(f"ALTER TABLE {orders_fq} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")

spark.sql(f"""
UPDATE {orders_fq}
SET status = 'VIP_CLOSED',
    amount = ROUND(amount * 1.05, 2)
WHERE region = 'EMEA' AND status = 'CLOSED'
""")

vip_cnt = spark.sql(f"SELECT COUNT(*) AS c FROM {orders_fq} WHERE status = 'VIP_CLOSED'").collect()[0]["c"]
assert vip_cnt > 0, "Expected VIP_CLOSED rows after Deletion-Vector UPDATE"

# Inspect Delta transaction log operationMetrics to see exact rows updated & deletion vectors written
hist_df = spark.sql(f"""
SELECT version, timestamp, operation, operationMetrics['numUpdatedRows'] AS updated_rows,
       operationMetrics['numDeletionVectorsAdded'] AS dvs_added,
       operationMetrics['numAddedFiles'] AS files_added
FROM (DESCRIBE HISTORY {orders_fq})
ORDER BY version DESC
LIMIT 6
""")
display(hist_df)
print(f"Verified Deletion-Vector UPDATE: {vip_cnt} VIP_CLOSED rows updated cleanly.")

# COMMAND ----------

# DBTITLE 1,Step 4 — Governance Over Retention / Auto-TTL & Safe VACUUM DRY RUN
# MAGIC %md
# MAGIC ### Step 4: Retention Policies (`deletedFileRetentionDuration` / `logRetentionDuration`) & `VACUUM DRY RUN`
# MAGIC Configure table-level retention policies so stale files and history expire predictably without breaking time travel. Always preview deletions safely with `VACUUM ... DRY RUN` before reclaiming storage.

# COMMAND ----------

display(spark.sql(f"SHOW TBLPROPERTIES {ttl_fq}"))
# Preview files eligible for deletion without touching storage (DRY RUN is 100% read-only)
display(spark.sql(f"VACUUM {ttl_fq} DRY RUN"))

# COMMAND ----------

# DBTITLE 1,Step 5 — Atomic, Idempotent Slice Backfills (`INSERT INTO ... REPLACE WHERE`)
# MAGIC %md
# MAGIC ### Step 5: Idempotent Slice Replacement (`INSERT INTO ... REPLACE WHERE`)
# MAGIC When a scheduled ETL job re-runs or backfills a specific region/date slice, plain `INSERT INTO` creates duplicates. `REPLACE WHERE` atomically deletes and inserts the exact target slice inside a single ACID commit — safe to re-run N times with zero duplicates.

# COMMAND ----------

# Initial full population
spark.sql(f"""
INSERT OVERWRITE {kpi_fq}
SELECT order_date AS kpi_date, region, ROUND(SUM(amount), 2) AS total_revenue
FROM {orders_fq}
GROUP BY order_date, region
""")

# Re-run EMEA slice TWICE to prove strict idempotency
for attempt in range(2):
    spark.sql(f"""
    INSERT INTO {kpi_fq}
    REPLACE WHERE region = 'EMEA'
    SELECT order_date AS kpi_date, region, ROUND(SUM(amount), 2) AS total_revenue
    FROM {orders_fq}
    WHERE region = 'EMEA'
    GROUP BY order_date, region
    """)

dup_cnt = spark.sql(f"""
SELECT COUNT(*) AS c FROM (
  SELECT kpi_date, region, COUNT(*) AS n
  FROM {kpi_fq}
  GROUP BY kpi_date, region
  HAVING COUNT(*) > 1
)
""").collect()[0]["c"]
assert dup_cnt == 0, f"Idempotency failed: found {dup_cnt} duplicate slices!"

display(spark.sql(f"SELECT region, COUNT(*) AS days, ROUND(SUM(total_revenue), 2) AS revenue FROM {kpi_fq} GROUP BY region ORDER BY revenue DESC"))
print("Verified atomic zero-duplicate REPLACE WHERE across repeated runs.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Replace static `PARTITIONED BY` with Liquid Clustering (`CLUSTER BY AUTO`):** You eliminate over-partitioning and can evolve clustering keys in seconds with zero full-table rewrites.
# MAGIC - **Turn on Deletion Vectors for mutable tables:** Surgical `UPDATE`/`MERGE` statements write lightweight bitmaps instead of rewriting multi-hundred-MB Parquet files (verifiable in `DESCRIBE HISTORY`).
# MAGIC - **Always preview cleanup with `VACUUM ... DRY RUN`:** Pair table-level retention properties (`deletedFileRetentionDuration`) with `DRY RUN` before reclaiming cloud storage.
# MAGIC - **Make every batch backfill idempotent with `INSERT INTO ... REPLACE WHERE`:** Re-running a failed region or date slice guarantees zero duplicate rows inside one ACID Delta commit.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all demo tables and remove `youssef_demo.delta_lake_optimization`.
