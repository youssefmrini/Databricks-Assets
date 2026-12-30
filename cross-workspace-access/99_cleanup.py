# Databricks notebook source
# DBTITLE 1,99 — Cleanup Demo Tables & Schema (Cross-Workspace Access)
# MAGIC %md
# MAGIC ## 99 — Clean Up Demo Assets (`Cross-Workspace Access`)
# MAGIC Drops every Delta table created by the showcase (`workspace_perimeters`, `cross_workspace_access_policies`, `serverless_access_events`, `cross_workspace_evaluation`) and removes the feature schema cleanly.
# MAGIC
# MAGIC - **Safety guard:** Refuses to drop protected schemas (`default`, `information_schema`, `system`, `main`, `public`).
# MAGIC - **Run via DAB:** `databricks bundle run cleanup_demo --var="catalog=youssef_demo" --var="schema=cross_workspace_access"`

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "cross_workspace_access", "Schema Name")
dbutils.widgets.dropdown("drop_schema", "true", ["true", "false"], "Drop Schema After Dropping Tables")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
DROP_SCHEMA = dbutils.widgets.get("drop_schema").strip().lower() == "true"

PROTECTED_SCHEMAS = {"default", "information_schema", "system", "main", "public"}
for name, val in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", val):
        raise ValueError(f"Invalid SQL identifier for {name}: {val!r}")
if SCHEMA.lower() in PROTECTED_SCHEMAS:
    raise ValueError(f"Refusing to clean protected schema: {SCHEMA!r}")

TABLES = [
    "cross_workspace_evaluation",
    "serverless_access_events",
    "cross_workspace_access_policies",
    "workspace_perimeters",
]

for tbl in TABLES:
    fq = f"`{CATALOG}`.`{SCHEMA}`.`{tbl}`"
    spark.sql(f"DROP TABLE IF EXISTS {fq}")
    print(f"Dropped table (if existed): {fq}")

if DROP_SCHEMA:
    spark.sql(f"DROP SCHEMA IF EXISTS `{CATALOG}`.`{SCHEMA}` CASCADE")
    print(f"Dropped schema (if existed): `{CATALOG}`.`{SCHEMA}`")

print("Cleanup complete.")
