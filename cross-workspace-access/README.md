# Cross-Workspace Access for Serverless Workloads (GA) — Showcase DAB

Companion Databricks Asset Bundle (DAB) and Serverless showcase notebooks for the NextGenLakehouse short video covering **Cross-workspace access for serverless workloads (GA)**.

## Architecture & How It Works
When Databricks workspaces enforce **IP access lists**, **front-end PrivateLink**, or **serverless egress control**, cross-workspace serverless calls require an explicit **two-gate, one-way** policy:
1. **Gate 1 — Source Egress Policy:** The source workspace's serverless egress policy allows traffic to the destination workspace ID.
2. **Gate 2 — Destination Ingress Policy:** The destination workspace's ingress policy explicitly allows traffic from the source workspace ID (with deny rules evaluated first).
3. **One-Way by Design:** Allowing `Workspace A -> Workspace B` does not automatically authorize `Workspace B -> Workspace A`.
4. **System Table Auditability:** `system.access.inbound_network` records ingress denials (including dry-run denials) and `system.access.outbound_network` records egress denials (with extended traffic logging for allowed traffic).

## Repository Files

| File | Purpose |
|---|---|
| [`01_network_policy_data_generator.py`](01_network_policy_data_generator.py) | Generates realistic synthetic Delta tables (`workspace_perimeters`, `cross_workspace_access_policies`, `serverless_access_events`) inside `youssef_demo.cross_workspace_access` (zero real workspace IDs or PII). |
| [`Cross-Workspace Access for Serverless Workloads.py`](Cross-Workspace%20Access%20for%20Serverless%20Workloads.py) | Evaluates every serverless event through both gates (`ALLOW` vs `DENY` with exact audit reason), verifies production `system.access.*` audit SQL, and prints an illustrative policy model. |
| [`99_cleanup.py`](99_cleanup.py) | Dedicated cleanup notebook — safely drops all 4 demo Delta tables and removes the feature schema (`DROP SCHEMA IF EXISTS ... CASCADE`). Refuses to drop `default` or system schemas. |
| [`databricks.yml`](databricks.yml) & [`resources/cross_workspace_access_job.yml`](resources/cross_workspace_access_job.yml) | Serverless **Databricks Asset Bundle (DAB)** orchestrating `generate_network_policy_data` → `run_cross_workspace_access_showcase` plus a 1-command `cleanup_demo` job. |

## Quickstart (Databricks Asset Bundles)

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run cross_workspace_access_demo -t dev
```

Override catalog/schema if desired: `--var="catalog=<your_catalog>" --var="schema=cross_workspace_access"`.

## Cleanup (Drop All Tables & Schema Built by This Demo)

```bash
databricks bundle run cleanup_demo -t dev
```

Or run `99_cleanup.py` directly in Databricks (`catalog=youssef_demo`, `schema=cross_workspace_access`, `drop_schema=true`).

## Official Documentation
- [Cross-workspace access for serverless workloads](https://docs.databricks.com/aws/en/security/network/front-end/cross-workspace-access)
- [Manage ingress for a workspace](https://docs.databricks.com/aws/en/security/network/front-end/manage-ingress-workspace)
- [Network access system tables](https://docs.databricks.com/aws/en/admin/system-tables/network)

## Release Updates (Evergreen Feature Folder)

| Date | Update |
|---|---|
| **2026-12-30** | Initial Cross-Workspace Access (GA) two-gate showcase, synthetic perimeter/event generator, `99_cleanup.py`, and Serverless DAB (`youssef_demo.cross_workspace_access`). |
