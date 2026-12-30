# Delta Lake Optimization, Liquid Clustering, Auto-TTL & `REPLACE USING`

Evergreen Databricks Asset Bundle (DAB) & Serverless showcase covering Delta Lake storage optimization, Liquid Clustering, Deletion Vectors, retention/TTL policies, and atomic idempotent batch replacement.

## Repository Files
| File | Purpose |
|---|---|
| [`01_delta_data_generator.py`](01_delta_data_generator.py) | Generates synthetic `orders_liquid`, `events_ttl`, and `daily_kpis_replace` Delta tables in `youssef_demo.delta_lake_optimization`. |
| [`Delta Lake Optimization & Liquid Clustering.py`](Delta%20Lake%20Optimization%20%26%20Liquid%20Clustering.py) | Demonstrates `CLUSTER BY`, `OPTIMIZE`, Deletion-Vector `UPDATE`, retention properties, and atomic `INSERT ... REPLACE WHERE`. |
| [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo tables & removes `youssef_demo.delta_lake_optimization`. |

## Quickstart & Cleanup
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run delta_lake_optimization_demo -t dev
# Clean up all tables & schema when done:
databricks bundle run cleanup_demo -t dev
```

## Official Documentation
- [Liquid clustering for Delta tables](https://docs.databricks.com/aws/en/delta/clustering)
- [OPTIMIZE](https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize)
- [Deletion vectors](https://docs.databricks.com/aws/en/delta/deletion-vectors)

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Consolidated Delta Optimization, Liquid Clustering, Deletion Vectors, Auto-TTL, and atomic `REPLACE` into one evergreen showcase + `99_cleanup.py`. |
