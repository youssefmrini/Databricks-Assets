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
| **99** | [`99_cleanup.py`](./99_cleanup.py) | Drops `youssef_demo.lakeflow_jobs_getting_started CASCADE` | — |

## Quickstart (Declarative Automation Bundles)

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run lakeflow_jobs_getting_started_master -t dev
```
