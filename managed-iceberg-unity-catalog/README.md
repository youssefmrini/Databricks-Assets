# Managed Apache Iceberg & Iceberg REST Views in Unity Catalog

Evergreen Databricks Asset Bundle (DAB) & Serverless showcase demonstrating open-format Delta Lake + Apache Iceberg interoperability (`UniForm` + governed views via Unity Catalog's Iceberg REST Catalog API).

## Repository Files
| File | Purpose |
|---|---|
| [`01_iceberg_data_generator.py`](01_iceberg_data_generator.py) | Creates Iceberg-compatible Unity Catalog table `shipments_iceberg_uniform` in `youssef_demo.managed_iceberg_unity_catalog`. |
| [`Managed Apache Iceberg & UniForm Views.py`](Managed%20Apache%20Iceberg%20%26%20UniForm%20Views.py) | Inspects Iceberg metadata properties and creates governed view `shipments_emea_view`. |
| [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo views/tables & removes `youssef_demo.managed_iceberg_unity_catalog`. |

## Quickstart & Cleanup
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run managed_iceberg_unity_catalog_demo -t dev
databricks bundle run cleanup_demo -t dev
```

## Official Documentation
- [Apache Iceberg tables in Databricks](https://docs.databricks.com/aws/en/iceberg/)

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Consolidated Managed Iceberg Tables + Iceberg REST Views (GA) into one evergreen showcase + `99_cleanup.py`. |
