# Lakeflow Jobs, Immutable DABs, Triggers & Pipeline Cost Observability

Evergreen Databricks Asset Bundle (DAB) & Serverless showcase covering immutable DAB deployments, multi-trigger Lakeflow Jobs, and pipeline SLA + DBU cost observability.

## Repository Files
| File | Purpose |
|---|---|
| [`01_job_telemetry_generator.py`](01_job_telemetry_generator.py) | Generates synthetic Lakeflow job run & DBU cost events in `youssef_demo.lakeflow_jobs_dabs_observability`. |
| [`Lakeflow Jobs Observability & Immutable DABs.py`](Lakeflow%20Jobs%20Observability%20%26%20Immutable%20DABs.py) | Aggregates reliability SLA & DBU spend per pipeline & trigger type into `pipeline_sla_summary`. |
| [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo tables & removes `youssef_demo.lakeflow_jobs_dabs_observability`. |

## Quickstart & Cleanup
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run lakeflow_jobs_dabs_observability_demo -t dev
databricks bundle run cleanup_demo -t dev
```

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Consolidated Immutable DABs, Multiple/Completion Triggers, and Pipeline Cost Observability into one evergreen showcase + `99_cleanup.py`. |
