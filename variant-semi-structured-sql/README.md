# `VARIANT` Semi-Structured Data & Manipulation Functions

Evergreen Databricks Asset Bundle (DAB) & Serverless showcase demonstrating native `VARIANT` storage, `parse_json`, `try_variant_get`, `schema_of_variant_agg`, and `LATERAL variant_explode` in Databricks SQL.

## Repository Files
| File | Purpose |
|---|---|
| [`01_variant_data_generator.py`](01_variant_data_generator.py) | Generates evolving nested JSON webhook payloads in `youssef_demo.variant_semi_structured_sql.raw_webhook_events`. |
| [`VARIANT Semi-Structured SQL Functions.py`](VARIANT%20Semi-Structured%20SQL%20Functions.py) | Infers schema automatically, extracts typed paths, explodes arrays, and writes `parsed_webhook_metrics`. |
| [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo tables & removes `youssef_demo.variant_semi_structured_sql`. |

## Quickstart & Cleanup
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run variant_semi_structured_sql_demo -t dev
databricks bundle run cleanup_demo -t dev
```

## Official Documentation
- [Query variant data](https://docs.databricks.com/aws/en/semi-structured/variant)

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Initial evergreen `VARIANT` manipulation & semi-structured SQL showcase + `99_cleanup.py`. |
