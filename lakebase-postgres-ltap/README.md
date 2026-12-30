# Lakebase Serverless Postgres — LTAP, Streaming Sink & Integrated CDC

Evergreen Databricks Asset Bundle (DAB) & Serverless showcase demonstrating the Lakehouse Transactional + Analytical Processing (LTAP) pattern bridging Lakebase Serverless Postgres and Unity Catalog Delta Lake.

## Repository Files
| File | Purpose |
|---|---|
| [`01_ltap_orders_generator.py`](01_ltap_orders_generator.py) | Generates synthetic operational OLTP transactions in `youssef_demo.lakebase_postgres_ltap`. |
| [`Lakebase Postgres LTAP & Streaming Sync.py`](Lakebase%20Postgres%20LTAP%20%26%20Streaming%20Sync.py) | Computes governed LTAP analytical rollups (`lakehouse_ltap_analytics`) from operational state. |
| [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo tables & removes `youssef_demo.lakebase_postgres_ltap`. |

## Quickstart & Cleanup
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run lakebase_postgres_ltap_demo -t dev
databricks bundle run cleanup_demo -t dev
```

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Consolidated Lakebase LTAP, Streaming Sink, and Integrated CDC patterns into one evergreen showcase + `99_cleanup.py`. |
