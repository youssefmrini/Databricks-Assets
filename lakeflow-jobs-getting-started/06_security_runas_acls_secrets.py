# Databricks notebook source
# DBTITLE 1,06 — Lakeflow Jobs Security: Run as Identity, Job ACLs, Budget Policies & Secrets
# MAGIC %md
# MAGIC # 06 · Lakeflow Jobs Security: `Run as` Identity, Job ACLs & Secrets
# MAGIC
# MAGIC **Why It's Useful:** Separate **who can view or trigger a job** (`CAN VIEW`, `CAN MANAGE RUN`, `CAN EDIT`, `CAN MANAGE`, `IS OWNER`) from **the identity that accesses Unity Catalog data (`run_as`)**. Run production jobs under a **Service Principal** or **Account Group**, never hardcode tokens (read via `dbutils.secrets.get`), and remember that **a default job parameter is NOT a security control** (`CAN MANAGE RUN` users can override manual run parameters).
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Manage identities, permissions, and privileges for Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/privileges)
# MAGIC - [Secret management on Databricks](https://docs.databricks.com/aws/en/security/secrets/)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "lakeflow_jobs_getting_started", "Schema Name")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for k, v in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(f"Invalid SQL identifier for {k}")

# Step 1: Audit current execution identity & demonstrate safe secret retrieval pattern
current_user = spark.sql("SELECT current_user() AS u").collect()[0]["u"]
print(f"Executing under identity: {current_user}")

# Safe secret lookup pattern (fails gracefully in demo workspace if scope is not created yet)
try:
    _ = dbutils.secrets.get(scope="orders-pipeline-secrets", key="external_api_token")
    print("Secret scope 'orders-pipeline-secrets' resolved cleanly (value redacted by Databricks).")
except Exception:
    print("Demo note: create a UC or workspace secret scope ('orders-pipeline-secrets') to read secrets at runtime.")

# Step 2: Materialize a governed ACL & Run-As reference matrix inside UC
acl_rows = [
    ("CAN VIEW", "View job configuration, run history, task status, and output logs"),
    ("CAN MANAGE RUN", "Trigger manual runs (with parameter overrides) and cancel active runs"),
    ("CAN EDIT", "Edit task and job settings on workspace-folder jobs (not run-as, delete, or ACLs)"),
    ("CAN MANAGE", "Full job definition edit, schedule pause/resume, and ACL management"),
    ("IS OWNER", "Default run-as identity (overridable to a Service Principal or Account Group)"),
]
acl_fq = f"`{CATALOG}`.`{SCHEMA}`.job_acl_reference"
spark.createDataFrame(acl_rows, ["permission_level", "capabilities"]).write.format("delta").mode("overwrite").saveAsTable(acl_fq)
display(spark.table(acl_fq))
assert spark.table(acl_fq).count() == 5

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verified DAB `run_as` Pattern (Service Principal or Account Group)
# MAGIC ```yaml
# MAGIC resources:
# MAGIC   jobs:
# MAGIC     sales_etl:
# MAGIC       name: sales-etl
# MAGIC       run_as:
# MAGIC         group_name: data-platform-engineers   # or service_principal_name: "<app-id>"
# MAGIC ```
# MAGIC
# MAGIC ### Key Takeaways
# MAGIC - Grant **least-privilege ACLs**: give analysts `CAN VIEW`, on-call operators `CAN MANAGE RUN`, and CI/CD pipelines `CAN MANAGE`.
# MAGIC - Always validate incoming job parameters (`re.fullmatch(...)`) because `CAN MANAGE RUN` users can override parameters on manual runs.
