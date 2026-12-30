# Unity Catalog Metric Views & Parameterized Semantic Layer

Evergreen Databricks Asset Bundle (DAB) & Serverless showcase demonstrating governed Unity Catalog Metric Views (`WITH METRICS LANGUAGE YAML`), `MEASURE(...)` aggregations, and parameterized KPI queries ready for AI/BI, Genie, and Power BI.

## Repository Files
| File | Purpose |
|---|---|
| [`01_sales_semantic_data_generator.py`](01_sales_semantic_data_generator.py) | Generates synthetic `sales_fact` Delta table in `youssef_demo.metric_views_semantic_layer`. |
| [`Unity Catalog Metric Views Semantic Layer.py`](Unity%20Catalog%20Metric%20Views%20Semantic%20Layer.py) | Creates a YAML-defined Metric View (`sales_metric_view`) and runs parameterized `MEASURE()` queries into `sales_kpi_summary`. |
| [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo views/tables & removes `youssef_demo.metric_views_semantic_layer`. |

## Quickstart & Cleanup
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run metric_views_semantic_layer_demo -t dev
databricks bundle run cleanup_demo -t dev
```

## Official Documentation
- [Unity Catalog metric views](https://docs.databricks.com/aws/en/metric-views/)

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Initial evergreen Unity Catalog Metric Views & parameterized KPI showcase + `99_cleanup.py`. |
