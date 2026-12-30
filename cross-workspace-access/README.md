# Cross-Workspace Access for Serverless Workloads (GA) — Showcase DAB

Companion Databricks Asset Bundle (DAB) and Serverless showcase notebook for the NextGenLakehouse short video covering **Cross-workspace access for serverless workloads (GA)**.

## What This Demo Covers
- **Two-gate policy evaluation:** Source serverless egress policy (**Gate 1**) + destination workspace ingress policy (**Gate 2**).
- **One-way by design:** Authorizing `Workspace A -> Workspace B` does not authorize `Workspace B -> Workspace A`.
- **Production audit queries:** Queries against `system.access.inbound_network` and `system.access.outbound_network` (with explicit skips for unavailable tables or missing grants). Ingress logs contain denials; outbound allowed events require extended network traffic logging.
- **100% synthetic data & Serverless compute:** Runs cleanly out of the box with zero secrets or real workspace IDs.

## Official Documentation
- [Cross-workspace access for serverless workloads](https://docs.databricks.com/aws/en/security/network/front-end/cross-workspace-access)
- [Manage ingress for a workspace](https://docs.databricks.com/aws/en/security/network/front-end/manage-ingress-workspace)
- [Network access system tables](https://docs.databricks.com/aws/en/admin/system-tables/network)

## Quickstart (Databricks Asset Bundles)
Requires an authenticated profile, Serverless enabled, and permission to create/overwrite demo tables in the target schema. Catalog and schema parameters accept letters, digits, and underscores, starting with a letter or underscore. The generator overwrites three synthetic source tables; the showcase replaces the evaluation table. This simulates policy decisions; it does not configure networking or make cross-workspace API calls. The printed policy model is illustrative, not an API payload. The job uses cost-oriented `STANDARD` Serverless mode.

```bash
databricks bundle validate -t dev --var="catalog=<your_catalog>" --var="schema=cross_workspace_access_demo"
databricks bundle deploy -t dev --var="catalog=<your_catalog>" --var="schema=cross_workspace_access_demo"
databricks bundle run cross_workspace_access_demo -t dev --var="catalog=<your_catalog>" --var="schema=cross_workspace_access_demo"
```
