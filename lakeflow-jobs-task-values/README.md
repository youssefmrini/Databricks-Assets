# Databricks Lakeflow Jobs Task Values — Pass Up to 8 MB JSON Between Tasks

Pass a roughly 1.8 MB synthetic commerce manifest directly between Lakeflow Jobs tasks using native JSON task values on Serverless Environment Version 6+ or Databricks Runtime 19+. This runnable showcase verifies canonical SHA-256 integrity, reconciles 6,000 orders across 60 shards and three regions, and publishes governed Delta Gold and audit tables without staging the manifest in files.

## Architecture

```text
generate_fake_data [Serverless Env v6]
  |-- 6,000 synthetic orders -> raw_order_events [Delta]
  |-- 60 shard registrations -> shard_catalog [Delta]
  |-- taskValues.set("batch_manifest", ~1.8 MB JSON dictionary)
  |-- compact keys: batch_id, manifest_bytes, manifest_sha256,
  |                 shard_count, priority_regions
  |
  | Dynamic Value References: batch_id + manifest_bytes -> widgets
  | taskValues.get(): manifest + SHA-256 + priority_regions
  v
run_showcase [Serverless Env v6]
  |-- canonical checksum verification + typed shard reconciliation
  |-- manifest_shard_reconciliation [Delta Gold]
  |-- region_sla_summary [Delta Gold]
  +-- task_value_handoff_audit [Delta audit snapshot + Delta history]
```

Previously, payloads beyond 49,344 bytes required temporary staging files in Volumes. Native JSON task values now carry up to 8 MB on the environments above; compact Dynamic Value References keep orchestration parameters readable while `dbutils.jobs.taskValues.get()` retrieves structured multi-MB metadata. Business records stay in Unity Catalog Delta tables.

## Repository Files

| File | Purpose |
| --- | --- |
| `01_task_values_data_generator.py` | Deterministic orders, shard registry, profiles, checksums, routing directives, and six published task values. |
| `Lakeflow Jobs 8 MB Task Values.py` | Five runnable steps from setup through checksum verification, reconciliation, payload routing, audit, and observability. |
| `99_cleanup.py` | Identifier-validated table cleanup and optional dedicated-schema removal, with protected-schema guards. |
| `databricks.yml` | Bundle name, catalog/schema variables, and development target. |
| `resources/task_values_job.yml` | Two-task serverless-v6 showcase and separate cleanup job. |
| `README.md` | Architecture, deployment, expected results, FAQ, and operational guidance. |

## Quickstart

Use a current Databricks CLI with environment-v6 bundle support and authenticate to your chosen workspace using your normal CLI profile. The workspace must support Serverless Environment Version 6; the bundled jobs explicitly select it. No workspace host, credentials, or external storage locations are embedded in this repository.

The default catalog `youssef_demo` must already exist. The executing principal needs `USE CATALOG`, `USE SCHEMA` on an existing schema, `CREATE SCHEMA` when creating the demo schema, and `CREATE TABLE` plus permission to replace the demo tables. Use an owned, dedicated schema; cleanup requires ownership or equivalent management privileges. System-table read access is optional.

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run lakeflow_jobs_task_values_demo -t dev
```

To select an authenticated profile, add `--profile YOUR_PROFILE` to each command. Override destinations consistently for validation, deployment, execution, and cleanup, for example:

```bash
databricks bundle validate -t dev --var catalog=your_catalog,schema=task_values_demo
databricks bundle deploy -t dev --var catalog=your_catalog,schema=task_values_demo
databricks bundle run lakeflow_jobs_task_values_demo -t dev --var catalog=your_catalog,schema=task_values_demo
```

The generator's default batch is `batch-2026-12-30-01`, with fixed synthetic event timestamps on December 30, 2026. Runs reproduce the same inputs; they do not depend on today's date. All order IDs, ownership labels, routing paths, and checksums are generated for this example: no real PII, secrets, or internal workspace URLs.

### Expected results

- Exactly 6,000 orders, 60 uniquely registered and reconciled shards, and three regional rollups: `us-east`, `eu-west`, and `ap-south`.
- A manifest between 1,500,000 and 2,200,000 canonical UTF-8 JSON bytes, targeting 1,800,000 bytes (about 36.5 times the legacy size).
- Per-shard metadata, 24 logical hourly partition paths per shard, full-population column histograms, sampled order SHA-256 entries, and actionable routing directives—not filler strings.
- Exact order-count and decimal-revenue reconciliation, zero missing or unexpected shards, and realistic SLA outcomes from region-dependent late arrivals.
- An upstream-verified audit row containing run ID, batch ID, byte size, MiB-valued `payload_mb`, transport classification, checksum evidence, shard count, and UTC timestamp.
- Delta history/detail output plus best-effort job-run timeline observability; absent system-table grants log a clean note without interrupting validation.

The generator checks both compact canonical serialization and ordinary JSON serialization sizes. Canonical SHA-256 and `manifest_bytes` always refer to `json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")`. Every table uses Delta overwrite with `overwriteSchema=true`, and the audit table is a **latest-run snapshot**, not an append-only compliance log; Delta history records successive writes. The job serializes its own runs. Do not run cleanup, interactive writes, or other deployments against the same schema concurrently.

## Cleanup

**Destructive:** the cleanup job drops the five showcase tables and then the entire configured schema with `CASCADE`, including any unrelated objects. Never point it at a shared schema. Protected schema names (`default`, `information_schema`, `system`, `main`, `public`) and the `system` catalog are rejected before any deletion.

```bash
databricks bundle run cleanup_demo -t dev
```

For table-only cleanup, run `99_cleanup.py` interactively with the same catalog/schema and set `drop_schema=false`. This preserves the schema and non-showcase objects. Cleanup removes data assets, not the deployed job definitions.

## Quick FAQ

**Q: Why use two handoff mechanisms?**  
A: Use Dynamic Value References such as `{{tasks.generate_fake_data.values.batch_id}}` for compact values up to 10,000 characters. Retrieve larger structured JSON up to 8 MB with `taskValues.get()` on Serverless Env v6+ / DBR 19+. For bulk datasets above 8 MB, persist Delta, Parquet, or a Volume artifact and pass only its URI.

**Q: Can I explore the showcase notebook interactively?**  
A: Yes. Run the generator notebook first with matching widgets, then run the showcase using `job_run_id=interactive_dev_run` and the matching `upstream_batch_id`. Its realistic 60-shard `debugValue` comes from `shard_catalog`. This smaller fallback exercises reconciliation without claiming to demonstrate a multi-MB job transfer; the audit records `checksum_verified=false`. The bundled job proves the large-payload handoff.

**Q: What happens if an upstream task value is missing?**  
A: Retrieval intentionally omits `default`, so job execution fails loudly. `debugValue` is only for interactive execution and cannot mask a missing production key.

**Q: Does SHA-256 authenticate the producer?**  
A: No. Matching canonical hashes establish integrity relative to the upstream digest. Use workspace access controls, job permissions, and Unity Catalog governance for authorization and trust.

**Q: How do I confirm the execution environment?**  
A: Inspect the deployed job's environment configuration: both tasks reference `serverless_v6` with `environment_version: "6"`. Step 1 also displays Python and Spark session diagnostics; it does not infer environment version from Python alone.

**Q: Are SLA breaches expected?**  
A: Yes. Synthetic regional late-arrival patterns can breach platinum, gold, or standard business thresholds while count/revenue reconciliation remains exact. Data mismatches, missing shards, and checksum differences fail verification.

## Official Databricks Documentation

- [Use task values to pass information between tasks](https://docs.databricks.com/aws/en/jobs/task-values)
- [Dynamic Value References](https://docs.databricks.com/aws/en/jobs/dynamic-value-references)
- [Serverless notebook and job environments](https://docs.databricks.com/aws/en/compute/serverless/dependencies)
- [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [Lakeflow Jobs system tables](https://docs.databricks.com/aws/en/admin/system-tables/jobs)

## Release Updates

| Date | Update |
| --- | --- |
| **2026-12-30** | Showcase release: Serverless Env v6, roughly 1.8 MB native JSON task-value handoff, canonical SHA-256 checks, 60-shard reconciliation, Gold/audit Delta tables, and dedicated cleanup. |

---

**NextGenLakehouse** · [nextgenlakehouse.com](https://nextgenlakehouse.com) · [@nextgenlakehouse](https://www.youtube.com/@nextgenlakehouse)
