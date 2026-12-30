# Databricks notebook source
# DBTITLE 1,Cross-Workspace Access for Serverless Workloads (GA) — Showcase
# MAGIC %md
# MAGIC # Cross-Workspace Access for Serverless Workloads (GA)
# MAGIC
# MAGIC When Databricks workspaces enforce **IP access lists**, **front-end PrivateLink**, or **serverless egress control**, cross-workspace calls from serverless compute require an explicit **two-gate, one-way** policy:
# MAGIC
# MAGIC 1. **Gate 1 — Source Policy (Egress):** The source workspace's serverless egress control allows calls to the destination workspace.
# MAGIC 2. **Gate 2 — Destination Policy (Ingress):** The destination workspace's ingress policy explicitly allows calls from the source workspace.
# MAGIC 3. **One-Way by Design:** Allowing `Workspace A -> Workspace B` does **not** automatically allow `Workspace B -> Workspace A`.
# MAGIC 4. **Network Auditability:** `system.access.inbound_network` logs ingress denials (including dry-run denials). `system.access.outbound_network` logs egress denials; allowed traffic requires extended network traffic logging.
# MAGIC
# MAGIC **Official Documentation:**
# MAGIC - [Cross-workspace access for serverless workloads](https://docs.databricks.com/aws/en/security/network/front-end/cross-workspace-access)
# MAGIC - [Manage ingress for a workspace](https://docs.databricks.com/aws/en/security/network/front-end/manage-ingress-workspace)
# MAGIC - [Network access system tables](https://docs.databricks.com/aws/en/admin/system-tables/network)

# COMMAND ----------

# DBTITLE 1,1. Load parameters
import re

dbutils.widgets.text("catalog", "youssef_demo", "Catalog Name")
dbutils.widgets.text("schema", "cross_workspace_access", "Schema Name")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
for parameter_name, parameter_value in [("catalog", CATALOG), ("schema", SCHEMA)]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", parameter_value):
        raise ValueError(f"{parameter_name} must be a simple SQL identifier")
print(f"Running Cross-Workspace Access showcase on `{CATALOG}`.`{SCHEMA}`")

# COMMAND ----------

# DBTITLE 1,2. Evaluate Two-Gate One-Way Cross-Workspace Policy on Serverless Events
eval_df = spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SCHEMA}`.cross_workspace_evaluation AS
SELECT
  e.event_id,
  e.event_time,
  src.workspace_name AS source_workspace,
  dst.workspace_name AS target_workspace,
  e.workload_type,
  e.api_endpoint,
  COALESCE(p.source_egress_allows_target, false) AS gate1_source_egress_ok,
  COALESCE(p.target_ingress_allows_source, false) AS gate2_target_ingress_ok,
  CASE
    WHEN COALESCE(p.source_egress_allows_target, false)
     AND COALESCE(p.target_ingress_allows_source, false)
    THEN 'ALLOW'
    ELSE 'DENY'
  END AS decision,
  CASE
    WHEN COALESCE(p.source_egress_allows_target, false)
     AND COALESCE(p.target_ingress_allows_source, false)
    THEN 'Both gates passed (one-way policy active)'
    WHEN NOT COALESCE(p.source_egress_allows_target, false)
     AND COALESCE(p.target_ingress_allows_source, false)
    THEN 'Blocked at Gate 1: Source serverless egress policy'
    WHEN COALESCE(p.source_egress_allows_target, false)
     AND NOT COALESCE(p.target_ingress_allows_source, false)
    THEN 'Blocked at Gate 2: Destination workspace ingress policy'
    ELSE 'Blocked at Both Gates (no cross-workspace policy)'
  END AS audit_reason
FROM `{CATALOG}`.`{SCHEMA}`.serverless_access_events e
JOIN `{CATALOG}`.`{SCHEMA}`.workspace_perimeters src ON src.workspace_id = e.source_workspace_id
JOIN `{CATALOG}`.`{SCHEMA}`.workspace_perimeters dst ON dst.workspace_id = e.target_workspace_id
LEFT JOIN `{CATALOG}`.`{SCHEMA}`.cross_workspace_access_policies p
  ON p.source_workspace_id = e.source_workspace_id
 AND p.target_workspace_id = e.target_workspace_id
ORDER BY e.event_time
""")

res = spark.table(f"`{CATALOG}`.`{SCHEMA}`.cross_workspace_evaluation")
display(res)

allow_cnt = res.filter("decision = 'ALLOW'").count()
deny_cnt = res.filter("decision = 'DENY'").count()
assert allow_cnt == 2 and deny_cnt == 4, f"Unexpected counts: ALLOW={allow_cnt}, DENY={deny_cnt}"
print(f"Verified two-gate evaluation: ALLOW={allow_cnt}, DENY={deny_cnt}")

# COMMAND ----------

# DBTITLE 1,3. Production Audit Queries — system.access.inbound_network & outbound_network
# MAGIC %md
# MAGIC With network system tables enabled, sample ingress and egress policy outcomes below. Ingress logs contain denials, not all successful calls; outbound allowed events require extended network traffic logging. These queries read live telemetry, not the synthetic events above.

# COMMAND ----------

from pyspark.errors import PySparkException

for sys_tbl in ["system.access.inbound_network", "system.access.outbound_network"]:
    try:
        cnt = spark.sql(f"""
          SELECT event_time, workspace_id, policy_outcome
          FROM {sys_tbl}
          WHERE event_time >= current_timestamp() - INTERVAL 7 DAYS
          ORDER BY event_time DESC
          LIMIT 5
        """).count()
        print(f"[LIVE] {sys_tbl}: accessible ({cnt} sample rows returned)")
    except Exception as ex:
        msg = str(ex)
        error_class = getattr(ex, "getErrorClass", lambda: "")() or ""
        if any(tok in (error_class + " " + msg) for tok in (
            "TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND", "CATALOG_NOT_FOUND",
            "INSUFFICIENT_PERMISSIONS", "PERMISSION_DENIED", "UNAUTHORIZED_ACCESS",
            "DELTA_SHARING_PROVISIONING_STATE_NOT_ACTIVE", "NOT_ENABLED",
        )):
            print(f"[SKIPPED] {sys_tbl}: system table not yet active or no SELECT grant ({error_class or type(ex).__name__}); query ready once enabled.")
        else:
            raise

# COMMAND ----------

# DBTITLE 1,4. Illustrative Policy Model (not an API request payload)
import json

example_policy = {
    "policy_name": "etl-to-analytics-cross-workspace",
    "source_workspace_id": "<source-workspace-id>",
    "destination_workspace_id": "<destination-workspace-id>",
    "direction": "ONE_WAY",
    "gates": {
        "source_egress_rule": "ALLOW destination_workspace_id",
        "destination_ingress_rule": "ALLOW source_workspace_id",
    },
    "audit_tables": [
        "system.access.inbound_network",
        "system.access.outbound_network",
    ],
}
print(json.dumps(example_policy, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC - **Every cross-workspace serverless call must pass two independent gates:** Source workspace serverless egress control (**Gate 1**) AND destination workspace ingress policy (**Gate 2**).
# MAGIC - **Allow rules are strictly one-way by numeric workspace ID:** Authorizing `Workspace A -> Workspace B` never implicitly opens `Workspace B -> Workspace A`.
# MAGIC - **Deny rules win first at ingress:** Pair identity/scope filters with deny-first ingress rules to keep strict perimeter isolation intact.
# MAGIC - **Audit every denial in Unity Catalog system tables:** Monitor `system.access.inbound_network` and `system.access.outbound_network` for dry-run and enforced denials.
# MAGIC - **Cleanup:** Run `databricks bundle run cleanup_demo -t dev` (or execute `99_cleanup.py`) to drop all tables and remove `youssef_demo.cross_workspace_access`.
