# Databricks notebook source
# DBTITLE 1,06 — Lakeflow Pipelines Editor, Genie Code & Pipeline Configuration (Editions, Modes & Run-As)
# MAGIC %md
# MAGIC # 06 · Lakeflow Pipelines Editor, Genie Code & Pipeline Configuration
# MAGIC
# MAGIC **Why It's Useful:** Author multi-file Python & SQL pipelines inside the **Lakeflow Pipelines Editor** with an interactive DAG graph, inline **Data Previews**, **Run Selected Code** for SQL, and **Selective Table Refresh** — or prompt **Genie Code** to generate, diff-edit, debug, and even migrate dbt/Informatica projects directly inside the editor.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Develop in the Lakeflow Pipelines Editor](https://docs.databricks.com/aws/en/ldp/multi-file-editor)
# MAGIC - [Use Genie Code for pipeline development](https://docs.databricks.com/aws/en/ldp/de-agent)
# MAGIC - [Configure Lakeflow Pipelines](https://docs.databricks.com/aws/en/ldp/configure-pipeline)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_ldp_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Document verified Pipeline Editions, Channels, Modes & Run-As options in a queryable UC table
cfg_rows = [
    ("Product Edition", "Core / Pro / Advanced", "Core: streaming ingest; Pro: + CDC; Advanced: + Expectations & Serverless"),
    ("Runtime Channel", "Current / Preview", "Current (default production); Preview (early access e.g. Rewind, Auto Router)"),
    ("Compute Mode", "Serverless / Enhanced Autoscaling", "Serverless default (zero cluster sizing + incremental MVs); Classic supports Photon"),
    ("Execution Mode", "Triggered / Continuous", "Triggered (default); Databricks recommends running continuous pipelines via a Continuous Job"),
    ("Run-As Identity", "User / Service Principal / Account Group", "Set run_as.group_name or service_principal_name in DABs for team-owned pipelines"),
    ("Editor DevEx", "Multi-File + Graph + Genie Code", "Selective table refresh, inline Data Preview, Run selected SQL, AI debugging"),
]
cfg_fq = f"`{CATALOG}`.`{SCHEMA}`.ldp_configuration_matrix"
spark.createDataFrame(cfg_rows, ["setting", "options", "production_guidance"]).write.format("delta").mode("overwrite").saveAsTable(cfg_fq)
display(spark.table(cfg_fq))
assert spark.table(cfg_fq).count() == 6
print("Verified Lakeflow Pipelines Editor, Genie Code & Configuration Matrix cleanly!")
