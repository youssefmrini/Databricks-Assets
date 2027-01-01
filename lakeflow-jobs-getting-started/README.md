# Databricks Lakeflow Jobs — Complete Getting-Started & 8 MB Task Values Showcase

Pass structured JSON task values up to **8 MB** between Databricks Lakeflow Jobs tasks on Databricks Runtime 19+ classic compute or Serverless environment version 6+, eliminating temporary inter-task JSON staging files. Run the three-task demo to publish a deterministic ~1.1 MB order-routing manifest, verify its SHA-256 integrity, reconcile regional totals, and persist Delta summaries and a transfer audit.

This evergreen showcase pairs hands-on notebooks with Declarative Automation Bundles (DABs) for a synthetic multi-region e-commerce workflow in `youssef_demo.lakeflow_jobs_getting_started`. Start with notebooks `00 → 03 → 15` for the focused handoff, or run the master job for the broader [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/) feature tour.

```text
setup_sample_data → parameters_and_task_values_demo → consume_8mb_task_values_demo
  raw_orders         set(batch_routing_manifest)        get() + SHA-256 + reconciliation
                     scalar dynamic references         Delta summaries + transfer audit
```

## Feature Modules & Notebooks

| # | Notebook | Lakeflow Jobs Features Covered | Official Docs |
|---|---|---|---|
| **00** | [`00_setup_sample_data.py`](./00_setup_sample_data.py) | Generates multi-region orders (`us`, `eu`, `apac`), UC Volume JSON arrivals, and job telemetry | [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/) |
| **01** | [`01_control_flow_ifelse_foreach.py`](./01_control_flow_ifelse_foreach.py) | `If/else` (`condition_task`), `For each` (`for_each_task` + `{{input}}`), and `Run if` dependencies | [If/else](https://docs.databricks.com/aws/en/jobs/conditional-tasks) · [For each](https://docs.databricks.com/aws/en/jobs/for-each) |
| **02** | [`02_event_triggers_file_table_continuous.py`](./02_event_triggers_file_table_continuous.py) | File Arrival (`wait_after_last_change_seconds`), Table Update (`ANY_UPDATED` / `ALL_UPDATED`), Quartz Cron & Continuous | [Triggers](https://docs.databricks.com/aws/en/jobs/triggers) · [File Arrival](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers) |
| **03** | [`03_job_parameters_and_task_values.py`](./03_job_parameters_and_task_values.py) | Job parameters, high-watermarks, optional upstream quality signals, ~1.1 MB structured manifest publication, compact byte-count and SHA-256 task values | [Parameters](https://docs.databricks.com/aws/en/jobs/parameters) · [Task values](https://docs.databricks.com/aws/en/jobs/task-values) · [Dynamic references](https://docs.databricks.com/aws/en/jobs/dynamic-value-references) |
| **04** | [`04_serverless_compute_queues_observability.py`](./04_serverless_compute_queues_observability.py) | Serverless `performance_target`, `environments`, retries/timeouts, `queue.enabled`, Repair runs & `system.lakeflow.job_run_timeline` | [Compute](https://docs.databricks.com/aws/en/jobs/compute) · [Repair](https://docs.databricks.com/aws/en/jobs/repair-job-failures) · [System Tables](https://docs.databricks.com/aws/en/admin/system-tables/jobs) |
| **05** | [`05_modular_orchestration_runjob_sql_dbt.py`](./05_modular_orchestration_runjob_sql_dbt.py) | Modular `run_job_task`, `sql_task`, `pipeline_task`, `dbt_task`, `python_wheel_task`, `dashboard_task`, `git_source` & webhooks | [Task Types](https://docs.databricks.com/aws/en/jobs/configure-task) · [Notifications](https://docs.databricks.com/aws/en/jobs/notifications) |
| **06** | [`06_security_runas_acls_secrets.py`](./06_security_runas_acls_secrets.py) | `Run as` Service Principals & Account Groups, Job ACLs (`CAN VIEW`..`IS OWNER`), and `dbutils.secrets.get` | [Privileges](https://docs.databricks.com/aws/en/jobs/privileges) · [Secrets](https://docs.databricks.com/aws/en/security/secrets/) |
| **07** | [`07_env_vars_task_lifecycle_backlog_maintenance.py`](./07_env_vars_task_lifecycle_backlog_maintenance.py) | Serverless environment variables, task parameters, disable/clone tasks, `STREAMING_BACKLOG_BYTES` alerts & maintenance windows | [Parameters](https://docs.databricks.com/aws/en/jobs/parameters) · [Maintenance Windows](https://docs.databricks.com/aws/en/ldp/maintenance-windows) |
| **08** | [`08_multi_triggers_job_completion_backfills.py`](./08_multi_triggers_job_completion_backfills.py) | Multiple triggers (`triggers` array with per-trigger `pause_status`), File Arrival + cron + Table Update + periodic, upstream job chaining, and backfills via `job_parameters` overrides | [Triggers](https://docs.databricks.com/aws/en/jobs/triggers) · [File Arrival](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers) · [Parameters](https://docs.databricks.com/aws/en/jobs/parameters) |
| **09** | [`09_health_rules_timeouts_retries.py`](./09_health_rules_timeouts_retries.py) | Job health rules (`RUN_DURATION_SECONDS`, `STREAMING_BACKLOG_*`), duration z-score and failure-rate checks, task timeouts, retries, and continuous `task_retry_mode` | [Task config](https://docs.databricks.com/aws/en/jobs/configure-task) · [Notifications](https://docs.databricks.com/aws/en/jobs/notifications) |
| **10** | [`10_notifications_webhooks_destinations.py`](./10_notifications_webhooks_destinations.py) | Webhook notifications (`on_failure`, `on_duration_warning_threshold_exceeded`, `on_streaming_backlog_exceeded`), notification destinations (Slack/Teams, PagerDuty, ServiceNow, Asana, OAuth webhooks), and smart muting (`no_alert_for_skipped_runs`, `no_alert_for_canceled_runs`, `alert_on_last_attempt`) | [Notifications](https://docs.databricks.com/aws/en/jobs/notifications) · [Task config](https://docs.databricks.com/aws/en/jobs/configure-task) |
| **11** | [`11_budget_policies_spend_attribution.py`](./11_budget_policies_spend_attribution.py) | Serverless budget policies (`budget_policy_id`, `custom_tags` in `system.billing.usage`), cost-center chargeback, wasted-DBU tracking, and budget status thresholds | [Billing system tables](https://docs.databricks.com/aws/en/admin/system-tables/billing) · [Serverless jobs](https://docs.databricks.com/aws/en/jobs/compute) |
| **12** | [`12_pyproject_base_env_session_restore.py`](./12_pyproject_base_env_session_restore.py) | Serverless `environments` (`environment_version`, `dependencies`, `base_environment`), `pyproject.toml` parsing with live package checks, session-restore snapshot logic, and structured log delivery to a UC Volume | [Serverless jobs](https://docs.databricks.com/aws/en/jobs/compute) · [Volumes](https://docs.databricks.com/aws/en/volumes/) |
| **13** | [`13_powerbi_jar_sql_alert_tasks.py`](./13_powerbi_jar_sql_alert_tasks.py) | `power_bi_task` semantic model refresh, serverless `spark_jar_task` (environment version 4+ with `java_dependencies`), `sql_task` alerts, and `condition_task` branching on a task value | [Task config](https://docs.databricks.com/aws/en/jobs/configure-task) · [If/else](https://docs.databricks.com/aws/en/jobs/conditional-tasks) · [Task values](https://docs.databricks.com/aws/en/jobs/task-values) |
| **14** | [`14_genie_code_ai_function_subset_runs.py`](./14_genie_code_ai_function_subset_runs.py) | SQL AI functions with incremental processing, subset-run selectors (`+task`, `task+`, `+task+`), `{{(job.start_time - 1.day).iso_date}}` date arithmetic, and SCD2 `system.lakeflow.jobs` / `job_tasks` catalogs | [Repair runs](https://docs.databricks.com/aws/en/jobs/repair-job-failures) · [System tables](https://docs.databricks.com/aws/en/admin/system-tables/jobs) |
| **15** | [`15_large_8mb_task_values_manifests.py`](./15_large_8mb_task_values_manifests.py) | Full manifest retrieval, UTF-8 byte measurement, canonical SHA-256 verification, unique routing partitions, regional reconciliation, Delta transfer audit, Serverless v6, and run observability | [Task values](https://docs.databricks.com/aws/en/jobs/task-values) · [Serverless environments](https://docs.databricks.com/aws/en/compute/serverless/dependencies) |
| **99** | [`99_cleanup.py`](./99_cleanup.py) | Validated identifiers, protected-schema guard, explicit cleanup of every showcase table, optional schema `CASCADE` via `drop_schema` | [Unity Catalog schemas](https://docs.databricks.com/aws/en/schemas/) |

### Feature Pairs (Deep Dives)

Each deep-dive notebook (`08`–`15`) pairs Lakeflow Jobs features into one realistic use case; `03` provides the manifest producer foundation.

| Deep Dive | Paired Features | Use Case | Builds on |
|---|---|---|---|
| **03** | Job parameters + structured task values + compact dynamic references | Publish an integrity-checked, multi-megabyte batch routing plan | `00`, `01` (optional quality signal) |
| **08** | Multiple triggers + job completion + backfills | Event-driven global orders orchestration | `02`, `03` |
| **09** | Health rules + timeouts & retries | Production SLA reliability & anomaly guard | `04`, `07` |
| **10** | Notification destinations + smart muting | Zero-noise incident routing | `05` |
| **11** | Serverless budget policies + budget delegation & thresholds | Data engineering FinOps & chargeback | `04` |
| **12** | Serverless environments + session restore & log delivery | Reproducible serverless Python & rapid failure recovery | `04`, `07` |
| **13** | Power BI refresh + serverless JAR + SQL alerts | Executive BI refresh & alert-driven branching | `05` |
| **14** | AI tasks + subset runs + date arithmetic + SCD2 system tables | Agentic data pipelines & surgical DAG execution | `03`, `04` |
| **15** | 8 MB task values + Serverless v6 + Delta audit + reconciliation | Production-ready, file-free JSON manifest handoff | `00`, `03` |

## Quickstart (Declarative Automation Bundles)

Replace `<your-profile>` with a Databricks CLI profile that can create jobs and read/write `youssef_demo.lakeflow_jobs_getting_started` (or override the `catalog` and `schema` bundle variables).

```bash
# 1. Validate the bundle configuration
databricks bundle validate -t dev --profile <your-profile>

# 2. Deploy jobs and notebooks to the workspace
databricks bundle deploy -t dev --profile <your-profile>

# 3. Run the focused setup → producer → consumer showcase
databricks bundle run lakeflow_jobs_8mb_task_values_demo -t dev --profile <your-profile> \
  --var="catalog=youssef_demo" --var="schema=lakeflow_jobs_getting_started"

# 4. Alternatively, run the complete feature tour
databricks bundle run lakeflow_jobs_getting_started_master -t dev --profile <your-profile>

# 5. After inspecting results, remove the demo data and dedicated schema
databricks bundle run cleanup_demo -t dev --profile <your-profile> \
  --var="catalog=youssef_demo" --var="schema=lakeflow_jobs_getting_started"
```

Use the same variable overrides for `bundle deploy` when choosing a different catalog or schema. The focused job pins all three tasks to Serverless environment version 6 and uses `performance_target: STANDARD`. The master job preserves its existing feature graph and adds the manifest consumer after `parameters_and_task_values_demo`; that producer reads the optional quality signal from `control_flow_demo`.

### Verify the Handoff

- Inspect **Task run details → Output** on `parameters_and_task_values_demo` for the JSON manifest and compact controls.
- Check the consumer's verification output: ~1.1 MB UTF-8 JSON, more than 20× the previous 49,344-byte size, 2,160 unique routing partitions, and exact SHA-256 agreement.
- Inspect `task_value_routed_partitions` for the latest batch's summaries and `task_value_manifest_audit` for append-only transfer records. Regional order/revenue totals reconcile exactly to `raw_orders`, including quarantined orders.
- Inspect `DESCRIBE HISTORY` and `DESCRIBE DETAIL` in notebook `15` for Delta metadata; its optional run-timeline query complements the mandatory integrity checks.

These are deterministic checks against synthetic orders, not a transfer-speed benchmark. Run one demo job at a time against the dedicated schema to keep its source snapshot and latest-batch summaries aligned.

### Cleanup

The `cleanup_demo` job drops every showcase table and the dedicated demo schema, including its volumes. To remove tables while retaining the schema and volumes, run `99_cleanup.py` interactively with `drop_schema=false`; protected shared schema names are always rejected. Stop active demo runs before cleanup.

To remove the deployed bundle resources separately:

```bash
databricks bundle destroy -t dev --profile <your-profile>
```

Run data cleanup before `bundle destroy`, which removes jobs and notebooks rather than the Unity Catalog demo data.

## Quick FAQ

**Q: What changed with task values?**

A: A valid JSON task value can now carry up to 8 MB on Databricks Runtime 19+ classic compute or Serverless environment version 6+. This showcase transfers a deterministic ~1.1 MB structured routing plan directly between tasks. See [task values](https://docs.databricks.com/aws/en/jobs/task-values) and the [December 2026 release update](https://docs.databricks.com/aws/en/release-notes/product/2026/december#pass-task-values-up-to-8-mb-between-lakeflow-jobs-tasks).

**Q: When should I use a dynamic reference instead of `get()`?**

A: Use `{{tasks.<task_name>.values.<value_name>}}` for compact controls across task types. In a downstream Python notebook, use `dbutils.jobs.taskValues.get()` for the complete multi-megabyte JSON manifest. See [dynamic value references](https://docs.databricks.com/aws/en/jobs/dynamic-value-references).

**Q: How do interactive runs and production errors behave?**

A: The consumer supplies a deterministic `debugValue` for interactive work and omits `default` so missing upstream values fail loudly in jobs. The producer's `upstream_task_key` is empty in the focused job and `control_flow_demo` in the master job.

**Q: How is correctness demonstrated?**

A: The consumer measures serialized UTF-8 bytes, verifies the canonical sorted-entry SHA-256 against both the manifest and the compact reference, rejects duplicate partition keys, reconciles regional totals, and asserts non-empty Delta outputs.

**Q: Where can I inspect or remove the results?**

A: View values in Task run details → Output and inspect the two Delta tables in the demo schema. Run `databricks bundle run cleanup_demo -t dev` with your profile to remove the demo data after inspection.

## Release Updates

| Showcase Update | Engineering Change | Official Reference |
|---|---|---|
| 2027-01-01 | Added the 8 MB task-values producer/consumer pair, focused Serverless v6 job, integrity and reconciliation checks, transfer audit, and guarded cleanup job. | [December 2026: 8 MB task values](https://docs.databricks.com/aws/en/release-notes/product/2026/december#pass-task-values-up-to-8-mb-between-lakeflow-jobs-tasks) · [Task values](https://docs.databricks.com/aws/en/jobs/task-values) · [Serverless environments](https://docs.databricks.com/aws/en/compute/serverless/dependencies) |

---

**NextGenLakehouse** · [nextgenlakehouse.com](https://nextgenlakehouse.com) · @nextgenlakehouse
