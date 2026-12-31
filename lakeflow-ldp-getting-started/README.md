# Lakeflow Spark Declarative Pipelines (LDP) — Complete Getting-Started Showcase

Hands-on, runnable **Serverless Lakeflow Spark Declarative Pipeline** (`from pyspark import pipelines as dp`) + 5 verification notebooks covering **all core features of [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/)** inside `youssef_demo.lakeflow_ldp_getting_started`.

## Pipeline Source & Feature Notebooks

| # | File | Lakeflow LDP Features Covered | Official Docs |
|---|---|---|---|
| **00** | [`00_setup_sample_data.py`](./00_setup_sample_data.py) | Seeds UC Volume JSON streams (orders, out-of-order CDC, US/EU telemetry, backfill) + Delta sink table | [LDP Overview](https://docs.databricks.com/aws/en/ldp/) |
| **Pipeline** | [`transformations/ldp_all_features_pipeline.py`](./transformations/ldp_all_features_pipeline.py) | Complete `from pyspark import pipelines as dp` pipeline implementing Modules 1–4 end-to-end | [Python Reference](https://docs.databricks.com/aws/en/ldp/developer/python-dev) |
| **01** | [`01_streaming_tables_materialized_views.py`](./01_streaming_tables_materialized_views.py) | Streaming Tables (`@dp.table`), Temporary Views (`@dp.temporary_view`), Materialized Views (`@dp.materialized_view`) + SQL side-by-side | [Concepts](https://docs.databricks.com/aws/en/ldp/concepts) · [Incremental Refresh](https://docs.databricks.com/aws/en/ldp/incremental-refresh) |
| **02** | [`02_auto_cdc_scd1_scd2_snapshots.py`](./02_auto_cdc_scd1_scd2_snapshots.py) | `dp.create_auto_cdc_flow` (SCD Type 1 & Type 2, out-of-order `sequence_by`, `apply_as_deletes`) | [AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc) |
| **03** | [`03_data_quality_expectations_quarantine.py`](./03_data_quality_expectations_quarantine.py) | `@dp.expect`, `@dp.expect_or_drop`, `@dp.expect_or_fail`, `@dp.expect_all_or_drop` + Quarantine Streaming Table | [Expectations](https://docs.databricks.com/aws/en/ldp/expectations) |
| **04** | [`04_append_flows_backfills_and_sinks.py`](./04_append_flows_backfills_and_sinks.py) | Multi-source `@dp.append_flow`, one-time backfill (`once=True`), and `dp.create_sink` (Delta / Kafka / custom Python) | [Flows](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow) · [Sinks](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-sink) |
| **05** | [`05_serverless_event_log_observability.py`](./05_serverless_event_log_observability.py) | Serverless pipelines, Dry run, Selective refresh & `system.lakeflow.pipeline_events` SQL observability | [Observability](https://docs.databricks.com/aws/en/ldp/observability) · [Event Log Schema](https://docs.databricks.com/aws/en/ldp/monitor-event-log-schema) |
| **99** | [`99_cleanup.py`](./99_cleanup.py) | Drops `youssef_demo.lakeflow_ldp_getting_started CASCADE` | — |

## Quickstart (Declarative Automation Bundles)

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run lakeflow_ldp_getting_started_runner -t dev
```
