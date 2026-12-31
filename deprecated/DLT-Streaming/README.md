# Lakeflow Pipelines (formerly DLT) / Streaming

Lakeflow Pipelines (formerly Delta Live Tables, or DLT) is the declarative way to build batch and streaming data pipelines in Python or SQL on the Databricks Data + AI Platform. These older example notebooks ingest CSV files with Auto Loader, apply data quality expectations, query the pipeline event log, and publish tables to more than one catalog and schema.

The notebooks use the original `dlt` Python module and, in some SQL examples, legacy `LIVE` syntax. Existing `dlt` Python code still works, but Databricks recommends the newer `pyspark.pipelines` names. The `LIVE` virtual schema is deprecated and planned for removal, so avoid it in new SQL pipelines.

| File | Type | Description |
|------|------|-------------|
| `01 - DLT Football (Python).py` | Python | Pipeline over football data (Python API). |
| `02 - DLT Football (SQL).sql` | SQL | Ingests football CSV files into three streaming tables with Auto Loader (SQL). |
| `03 - DLT Demo (dbdemos).py` | Python | Installs the `dlt-loans` sample from `dbdemos`. |
| `04 - DLT Event Logs.sql` | SQL | Query the pipeline event log for observability. |
| `05 - Direct Publish Mode.py` | Python | Publish tables to different catalogs and schemas from one pipeline. |
| `06 - Query Pipeline Results.sql` | SQL | Query a pipeline's event log for data quality and user actions. |
| `07 - DLT Quickstart (Baby Names).sql` | SQL | Quickstart pipeline using the baby-names dataset. |

## Databricks documentation

- [Spark Declarative Pipelines on Lakeflow](https://docs.databricks.com/aws/en/ldp/)
- [Lakeflow Pipelines (formerly DLT): what changed](https://docs.databricks.com/aws/en/ldp/concepts/where-is-dlt)
- [Pipeline event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs)
- [LIVE schema (legacy)](https://docs.databricks.com/aws/en/ldp/live-schema)
