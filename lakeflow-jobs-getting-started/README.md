# Lakeflow Jobs — Complete Getting-Started Showcase (Databricks Data + AI Platform)

Hands-on, runnable notebooks and Declarative Automation Bundles (DABs) covering **all core features of [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/)** using a realistic multi-region e-commerce orders use case inside `youssef_demo.lakeflow_jobs_getting_started`.

## Feature Modules & Notebooks

| # | Notebook | Lakeflow Jobs Features Covered | Official Docs |
|---|---|---|---|
| **00** | [`00_setup_sample_data.py`](./00_setup_sample_data.py) | Generates multi-region orders (`us`, `eu`, `apac`), UC Volume JSON arrivals, and job telemetry | [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/) |
| **01** | [`01_control_flow_ifelse_foreach.py`](./01_control_flow_ifelse_foreach.py) | `If/else` (`condition_task`), `For each` (`for_each_task` + `{{input}}`), and `Run if` dependencies | [If/else](https://docs.databricks.com/aws/en/jobs/conditional-tasks) · [For each](https://docs.databricks.com/aws/en/jobs/for-each) |
| **02** | [`02_event_triggers_file_table_continuous.py`](./02_event_triggers_file_table_continuous.py) | File Arrival (`wait_after_last_change_seconds`), Table Update (`ANY_UPDATED` / `ALL_UPDATED`), Quartz Cron & Continuous | [Triggers](https://docs.databricks.com/aws/en/jobs/triggers) · [File Arrival](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers) |
| **03** | [`03_job_parameters_and_task_values.py`](./03_job_parameters_and_task_values.py) | Job parameters, `dbutils.jobs.taskValues` (`set`/`get` with `debugValue`), and `{{job.run_id}}` / `{{tasks.<name>.values.<v>}}` | [Parameters](https://docs.databricks.com/aws/en/jobs/parameters) · [Task Values](https://docs.databricks.com/aws/en/jobs/task-values) |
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
| **99** | [`99_cleanup.py`](./99_cleanup.py) | Drops `youssef_demo.lakeflow_jobs_getting_started CASCADE` | — |

### Feature Pairs (Deep Dives)

Each deep-dive notebook (`08`–`14`) pairs two or more Lakeflow Jobs features into one use case, so you can learn the features together in a realistic scenario.

| Deep Dive | Paired Features | Use Case | Builds on |
|---|---|---|---|
| **08** | Multiple triggers + job completion + backfills | Event-driven global orders orchestration | `02`, `03` |
| **09** | Health rules + timeouts & retries | Production SLA reliability & anomaly guard | `04`, `07` |
| **10** | Notification destinations + smart muting | Zero-noise incident routing | `05` |
| **11** | Serverless budget policies + budget delegation & thresholds | Data engineering FinOps & chargeback | `04` |
| **12** | Serverless environments + session restore & log delivery | Reproducible serverless Python & rapid failure recovery | `04`, `07` |
| **13** | Power BI refresh + serverless JAR + SQL alerts | Executive BI refresh & alert-driven branching | `05` |
| **14** | AI tasks + subset runs + date arithmetic + SCD2 system tables | Agentic data pipelines & surgical DAG execution | `03`, `04` |

## Quickstart (Declarative Automation Bundles)

Replace `<your-profile>` with a Databricks CLI profile that can create jobs and read/write `youssef_demo.lakeflow_jobs_getting_started` (or override the `catalog` and `schema` bundle variables).

```bash
# 1. Validate the bundle configuration
databricks bundle validate -t dev --profile <your-profile>

# 2. Deploy jobs and notebooks to the workspace
databricks bundle deploy -t dev --profile <your-profile>

# 3. Run the complete master job (all 16 tasks, including the escalation sub-job)
databricks bundle run lakeflow_jobs_getting_started_master -t dev --profile <your-profile>
```

The master job (`lakeflow_jobs_getting_started_master`) runs `00_setup_sample_data` first. Every other task depends on it, so the feature notebooks run in parallel once the sample data is ready.

### Cleanup

To remove the demo schema and every table it created, run notebook `99_cleanup.py` as a one-off task, or run:

```bash
databricks bundle destroy -t dev --profile <your-profile>
```

`bundle destroy` removes the deployed jobs and notebooks. It does not drop the `youssef_demo.lakeflow_jobs_getting_started` schema. Use `99_cleanup.py` for that.
