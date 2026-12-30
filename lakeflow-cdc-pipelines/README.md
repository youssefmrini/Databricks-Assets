# Lakeflow CDC Pipelines — Surgical Repair & Target Freshness Monitoring

Evergreen Databricks Asset Bundle (DAB) & Serverless showcase demonstrating sequence-ordered CDC deduplication, surgical repair without full refresh, and target freshness SLA monitoring.

## Repository Files
| File | Purpose |
|---|---|
| [`01_cdc_feed_generator.py`](01_cdc_feed_generator.py) | Generates synthetic CDC `INSERT`/`UPDATE`/`DELETE` + correction events in `youssef_demo.lakeflow_cdc_pipelines`. |
| [`Lakeflow CDC Repair & Freshness Monitoring.py`](Lakeflow%20CDC%20Repair%20%26%20Freshness%20Monitoring.py) | Applies latest-sequence CDC state into `customers_silver_cdc` and builds `cdc_freshness_sla`. |
| [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo tables & removes `youssef_demo.lakeflow_cdc_pipelines`. |

## Quickstart & Cleanup
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run lakeflow_cdc_pipelines_demo -t dev
databricks bundle run cleanup_demo -t dev
```

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Consolidated CDC Repair Without Full Refresh + Target Freshness SLA Monitor into one evergreen showcase + `99_cleanup.py`. |
