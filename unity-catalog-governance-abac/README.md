# Unity Catalog Governance: ABAC, Tags, Masking, `UNDROP` & Lineage

Evergreen Databricks Asset Bundle (DAB) & Serverless showcase covering Unity Catalog tagging, ABAC/column-masked views, instant `DROP` + `UNDROP TABLE` recovery, and `system.access.table_lineage` impact analysis.

## Repository Files
| File | Purpose |
|---|---|
| [`01_governance_data_generator.py`](01_governance_data_generator.py) | Generates synthetic customer PII records in `youssef_demo.unity_catalog_governance_abac`. |
| [`Unity Catalog Governance ABAC & UNDROP.py`](Unity%20Catalog%20Governance%20ABAC%20%26%20UNDROP.py) | Tags PII columns, builds a masked governed view, executes live `DROP` + `UNDROP TABLE`, and queries lineage. |
| [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo views/tables & removes `youssef_demo.unity_catalog_governance_abac`. |

## Quickstart & Cleanup
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run unity_catalog_governance_abac_demo -t dev
databricks bundle run cleanup_demo -t dev
```

## Official Documentation
- [ABAC in Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac)
- [UNDROP TABLE](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-undrop-table)

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Consolidated ABAC on Views, Tagging, `UNDROP`, and Lineage Impact Analysis into one evergreen showcase + `99_cleanup.py`. |
