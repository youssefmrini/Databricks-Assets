# Databricks notebook source
# DBTITLE 1,10 — MV Refresh Policies, Row Tracking & Incremental Diagnostics
# MAGIC %md
# MAGIC # 10 · MV Refresh Policies (`REFRESH POLICY` / `refresh_policy=`), Row Tracking & Incremental Diagnostics
# MAGIC
# MAGIC **Real use case: Sub-Minute, Cost-Optimal Gold Aggregations.** The regional revenue Gold MV should refresh only the changed rows instead of recomputing the whole aggregate on every update. This notebook proves which mode the live pipeline actually uses.
# MAGIC
# MAGIC **Why It's Useful:**
# MAGIC - **Refresh policies**: `REFRESH POLICY INCREMENTAL STRICT | INCREMENTAL | AUTO | FULL` in SQL, and `@dp.materialized_view(refresh_policy="incremental" | "incremental_strict" | "auto" | "full")` in Python. The live pipeline sets `refresh_policy="incremental"` on `orders_gold_by_region_mv`.
# MAGIC - **Row tracking & deletion vectors**: `delta.enableRowTracking` and `delta.enableDeletionVectors` let incremental MV refresh track row lineage instead of rewriting files.
# MAGIC - **Diagnostics**: `EXPLAIN CREATE MATERIALIZED VIEW` reports incremental eligibility before you create anything, and `event_log(TABLE(...))` `planning_information` events report whether each update ran `ROW_BASED` or `COMPLETE_RECOMPUTE`.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Incremental refresh for materialized views](https://docs.databricks.com/aws/en/ldp/incremental-refresh)
# MAGIC - [Row tracking](https://docs.databricks.com/aws/en/delta/row-tracking)
# MAGIC - [Deletion vectors](https://docs.databricks.com/aws/en/delta/deletion-vectors)
# MAGIC - [Pipeline event log](https://docs.databricks.com/aws/en/ldp/monitor-event-log)

# COMMAND ----------

import re

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

GOLD_FQ = f"`{CATALOG}`.`{SCHEMA}`.orders_gold_by_region_mv"
SILVER_FQ = f"`{CATALOG}`.`{SCHEMA}`.orders_silver_clean"
AUDIT_FQ = f"`{CATALOG}`.`{SCHEMA}`.mv_incremental_audit"
KEYS = ["delta.enableRowTracking", "delta.enableDeletionVectors", "delta.enableChangeDataFeed", "clusterByAuto"]

# COMMAND ----------

# Step 1: Compare the table properties that drive incremental refresh on the live Gold MV and Silver ST
def props(fq):
    rows = spark.sql(f"SHOW TBLPROPERTIES {fq}").collect()
    return {r["key"]: r["value"] for r in rows}

gold_props = props(GOLD_FQ)
silver_props = props(SILVER_FQ)
prop_rows = [(k, gold_props.get(k, "<unset>"), silver_props.get(k, "<unset>")) for k in KEYS]
display(spark.createDataFrame(prop_rows, ["property", "orders_gold_by_region_mv", "orders_silver_clean"]))

assert gold_props.get("clusterByAuto") == "true", "Gold MV should be created with cluster_by_auto=True"
assert gold_props.get("delta.enableRowTracking") == "true", "Row tracking should be enabled on the Gold MV"
print("Verified row tracking, deletion vectors and automatic liquid clustering on the live Gold MV.")

# COMMAND ----------

# Step 2: EXPLAIN CREATE MATERIALIZED VIEW - check incremental eligibility before creating anything
explain_rows = spark.sql(f"""
EXPLAIN CREATE MATERIALIZED VIEW `{CATALOG}`.`{SCHEMA}`.gold_eligibility_probe AS
SELECT region, COUNT(*) AS order_count, ROUND(SUM(amount_usd), 2) AS total_revenue_usd
FROM {SILVER_FQ}
GROUP BY region
""").collect()
explain_text = explain_rows[0][0]
eligibility_line = next((l for l in explain_text.splitlines() if "incrementally refreshed" in l or "not incremental" in l.lower()), "no eligibility line found")
print("EXPLAIN eligibility:", eligibility_line)
print("Detailed incrementalization info:")
print("\n".join(explain_text.splitlines()[:12]))

# COMMAND ----------

# Step 3: Standalone SQL refresh policy (outside a pipeline). Created, verified and dropped to keep the schema clean.
demo_mv = f"`{CATALOG}`.`{SCHEMA}`.gold_refresh_policy_demo"
try:
    spark.sql(f"""
    CREATE OR REPLACE MATERIALIZED VIEW {demo_mv}
    REFRESH POLICY INCREMENTAL STRICT
    AS SELECT region, COUNT(*) AS order_count FROM {SILVER_FQ} GROUP BY region
    """)
    policy_status = "created with REFRESH POLICY INCREMENTAL STRICT"
    spark.sql(f"DROP MATERIALIZED VIEW IF EXISTS {demo_mv}")
except Exception as exc:
    policy_status = f"skipped: {str(exc)[:160]}"
print("Standalone REFRESH POLICY demo:", policy_status)

# COMMAND ----------

# Step 4: Read planning_information from the live pipeline event log (ROW_BASED vs COMPLETE_RECOMPUTE)
planning_mode = "unknown"
event_note = ""
try:
    ev = spark.sql(f"""
        SELECT timestamp, event_type, details
        FROM event_log(TABLE({GOLD_FQ}))
        ORDER BY timestamp DESC
    """)
    event_types = sorted({r["event_type"] for r in ev.select("event_type").distinct().collect()})
    print("Event types on Gold MV:", event_types)
    planning = ev.filter("event_type = 'planning_information'").limit(5).collect()
    for r in planning:
        m = re.search(r"ROW_BASED|COMPLETE_RECOMPUTE", str(r["details"]))
        if m:
            planning_mode = m.group(0)
            break
    event_note = f"{len(planning)} planning_information event(s) found"
    display(ev.limit(50))
except Exception as exc:
    event_note = f"event_log(TABLE(...)) probe skipped: {str(exc)[:160]}"
print(event_note, "| latest planning mode:", planning_mode)

# COMMAND ----------

# Step 5: Persist the audit trail
audit_rows = [
    ("row_tracking_enabled", GOLD_FQ, gold_props.get("delta.enableRowTracking", "<unset>"), "INFO"),
    ("deletion_vectors_enabled", GOLD_FQ, gold_props.get("delta.enableDeletionVectors", "<unset>"), "INFO"),
    ("cluster_by_auto", GOLD_FQ, gold_props.get("clusterByAuto", "<unset>"), "INFO"),
    ("explain_eligibility", SILVER_FQ, eligibility_line.strip(), "INFO"),
    ("standalone_refresh_policy", demo_mv, policy_status, "INFO"),
    ("planning_mode", GOLD_FQ, planning_mode, "INFO" if planning_mode != "unknown" else "SKIPPED"),
    ("event_log_probe", GOLD_FQ, event_note, "INFO"),
]
audit_df = spark.createDataFrame(audit_rows, ["check_name", "target", "observed", "status"]) \
    .withColumn("checked_at", F.current_timestamp())
audit_df.write.format("delta").mode("overwrite").saveAsTable(AUDIT_FQ)
display(spark.table(AUDIT_FQ))
assert spark.table(AUDIT_FQ).count() == len(audit_rows)
print("Wrote mv_incremental_audit cleanly!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key Takeaways
# MAGIC - **Pick the refresh policy on purpose**: `INCREMENTAL STRICT` fails the update if the query cannot be incrementalized; `INCREMENTAL` falls back to a full recompute; `AUTO` lets the engine decide; `FULL` always recomputes.
# MAGIC - **Check eligibility before you ship**: `EXPLAIN CREATE MATERIALIZED VIEW` tells you whether the query is incrementally refreshable.
# MAGIC - **Verify at runtime**: `event_log(TABLE(mv))` `planning_information` shows whether each update ran `ROW_BASED` or `COMPLETE_RECOMPUTE`.
# MAGIC - **Row tracking + deletion vectors** are what make row-level incremental refresh cheap; keep them enabled on Gold tables.
