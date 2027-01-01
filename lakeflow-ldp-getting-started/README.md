# Lakeflow Spark Declarative Pipelines (LDP) — Complete Getting-Started Showcase

Hands-on, runnable **Serverless Lakeflow Spark Declarative Pipeline** (`from pyspark import pipelines as dp`) plus 16 verification notebooks and a cleanup notebook, covering **the core features of [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/)** inside `youssef_demo.lakeflow_ldp_getting_started`.

## Notebooks, Pipeline & Tests

| # | File | Lakeflow LDP Features Covered | Official Docs |
|---|---|---|---|
| **00** | [`00_setup_sample_data.py`](./00_setup_sample_data.py) | Seeds UC Volume JSON streams (orders, out-of-order CDC, US/EU telemetry, backfill) + Delta sink table | [LDP Overview](https://docs.databricks.com/aws/en/ldp/) |
| **Pipeline** | [`transformations/ldp_all_features_pipeline.py`](./transformations/ldp_all_features_pipeline.py) | Complete `from pyspark import pipelines as dp` pipeline: Modules 1–4 plus `private=True` staging table and `refresh_policy="incremental"` on the Gold MV | [Python Reference](https://docs.databricks.com/aws/en/ldp/developer/python-dev) |
| **01** | [`01_streaming_tables_materialized_views.py`](./01_streaming_tables_materialized_views.py) | Streaming Tables (`@dp.table`), Temporary Views (`@dp.temporary_view`), Materialized Views (`@dp.materialized_view`) + SQL side-by-side | [Concepts](https://docs.databricks.com/aws/en/ldp/concepts) · [Incremental Refresh](https://docs.databricks.com/aws/en/ldp/incremental-refresh) |
| **02** | [`02_auto_cdc_scd1_scd2_snapshots.py`](./02_auto_cdc_scd1_scd2_snapshots.py) | `dp.create_auto_cdc_flow` (SCD Type 1 & Type 2, out-of-order `sequence_by`, `apply_as_deletes`) | [AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc) |
| **03** | [`03_data_quality_expectations_quarantine.py`](./03_data_quality_expectations_quarantine.py) | `@dp.expect`, `@dp.expect_or_drop`, `@dp.expect_or_fail`, `@dp.expect_all_or_drop` + Quarantine Streaming Table | [Expectations](https://docs.databricks.com/aws/en/ldp/expectations) |
| **04** | [`04_append_flows_backfills_and_sinks.py`](./04_append_flows_backfills_and_sinks.py) | Multi-source `@dp.append_flow`, one-time backfill (`once=True`), and `dp.create_sink` (Delta / Kafka / custom Python) | [Flows](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow) · [Sinks](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-sink) |
| **05** | [`05_serverless_event_log_observability.py`](./05_serverless_event_log_observability.py) | Serverless pipelines, Dry run, Selective refresh & `system.lakeflow.pipeline_events` SQL observability | [Observability](https://docs.databricks.com/aws/en/ldp/observability) · [Event Log Schema](https://docs.databricks.com/aws/en/ldp/monitor-event-log-schema) |
| **06** | [`06_editor_genie_code_and_configure_pipeline.py`](./06_editor_genie_code_and_configure_pipeline.py) | Lakeflow Pipelines Editor, Genie Code, Editions (Core/Pro/Advanced), Channels, Modes & Run-As Groups | [Editor](https://docs.databricks.com/aws/en/ldp/multi-file-editor) · [Genie Code](https://docs.databricks.com/aws/en/ldp/de-agent) · [Configure](https://docs.databricks.com/aws/en/ldp/configure-pipeline) |
| **07** | [`07_unit_testing_cli_parameters_dab.py`](./07_unit_testing_cli_parameters_dab.py) & [`tests/test_ldp_pipeline.py`](./tests/test_ldp_pipeline.py) | `TestPipeline` + `pytest` unit tests, `databricks pipelines test --junit-xml`, Parameters & Convert to DAB | [Unit Testing](https://docs.databricks.com/aws/en/ldp/unit-testing) · [CLI Tests](https://docs.databricks.com/aws/en/ldp/unit-testing-cli) · [Convert to DAB](https://docs.databricks.com/aws/en/ldp/convert-to-dab) |
| **08** | [`08_merge_flows_auto_router_and_rewind.py`](./08_merge_flows_auto_router_and_rewind.py) | Conditional `@dp.merge_flow`, `dp.create_auto_router` fan-out & Point-in-Time Pipeline Rewind (`rewind_spec`) | [MERGE Flows](https://docs.databricks.com/aws/en/ldp/flows-merge) · [Auto Router](https://docs.databricks.com/aws/en/ldp/auto-router) · [Rewind](https://docs.databricks.com/aws/en/ldp/rewind) |
| **09** | [`09_gdpr_watermarks_and_external_access.py`](./09_gdpr_watermarks_and_external_access.py) | GDPR `DELETE` + `skipChangeCommits` + `auto_ttl` + `REORG PURGE`, Stateful Watermarks & External Delta/Iceberg Access | [GDPR](https://docs.databricks.com/aws/en/ldp/gdpr) · [Watermarks](https://docs.databricks.com/aws/en/ldp/stateful-processing) · [External Access](https://docs.databricks.com/aws/en/ldp/external-access) |
| **10** | [`10_incremental_refresh_policies_row_tracking.py`](./10_incremental_refresh_policies_row_tracking.py) | MV `REFRESH POLICY` / `refresh_policy=`, Row Tracking & Deletion Vectors, `EXPLAIN CREATE MATERIALIZED VIEW`, `event_log` `planning_information` (`ROW_BASED` vs `COMPLETE_RECOMPUTE`) | [Incremental Refresh](https://docs.databricks.com/aws/en/ldp/incremental-refresh) · [Row Tracking](https://docs.databricks.com/aws/en/delta/row-tracking) |
| **11** | [`11_realtime_mode_update_flow_foreach_sink.py`](./11_realtime_mode_update_flow_foreach_sink.py) | Real-Time Mode (`pipelines.trigger: RealTime`), `@dp.update_flow`, `@dp.foreach_sink` per-row handlers (code patterns syntax-checked; no continuous run) | [Real-time mode](https://docs.databricks.com/aws/en/ldp/real-time-mode) · [Update flow](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-update-flow) · [foreach_sink](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-foreach-sink) |
| **12** | [`12_streaming_ingestion_kafka_sqs_read_files.py`](./12_streaming_ingestion_kafka_sqs_read_files.py) | `read_files` on Volumes, `schemaHints` + `_rescued_data` schema drift, `read_kafka` / `read_kinesis` / `read_pubsub` / `read_sqs` templates | [read_files](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files) · [Auto Loader schema](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema) |
| **13** | [`13_uc_governance_private_tables_filters_masks.py`](./13_uc_governance_private_tables_filters_masks.py) | `private=True` staging table (not published), UC row filters & column masks, governed tags, `SET OWNER TO`, multi-catalog publishing | [Row filters & masks](https://docs.databricks.com/aws/en/tables/row-and-column-filters) · [Tags](https://docs.databricks.com/aws/en/database-objects/tags) |
| **14** | [`14_liquid_clustering_override_schema_iceberg.py`](./14_liquid_clustering_override_schema_iceberg.py) | `cluster_by` vs `cluster_by_auto`, `CLUSTER BY AUTO`, generated columns, `override_schema` (Beta), managed Iceberg `format="iceberg"` | [Liquid clustering](https://docs.databricks.com/aws/en/delta/clustering) · [Iceberg in Lakeflow](https://docs.databricks.com/aws/en/ldp/iceberg) |
| **15** | [`15_replace_using_replace_where_depends_on.py`](./15_replace_using_replace_where_depends_on.py) | `REPLACE USING (keys) SEQUENCE BY`, `REPLACE WHERE` partition rebuilds, `DEPENDS ON` flow ordering, SCD2 `__START_AT` / `__END_AT` checks, selective-null AUTO CDC | [Flows](https://docs.databricks.com/aws/en/ldp/flows) · [AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc) |
| **16** | [`16_standalone_serverless_import_checkpoint.py`](./16_standalone_serverless_import_checkpoint.py) | Standalone Serverless MV/ST outside a pipeline, SQL `CONSTRAINT ... EXPECT`, `import_checkpoint` migration, versionless & target freshness, maintenance windows, DLT-META templates, `pipeline_events` readiness probe | [Standalone](https://docs.databricks.com/aws/en/ldp/standalone) · [Event log](https://docs.databricks.com/aws/en/ldp/monitor-event-log) · [DLT-META](https://github.com/databrickslabs/dlt-meta) |
| **99** | [`99_cleanup.py`](./99_cleanup.py) | Drops `youssef_demo.lakeflow_ldp_getting_started CASCADE` | — |

**Unit tests:** [`tests/test_ldp_pipeline.py`](./tests/test_ldp_pipeline.py) runs `TestPipeline` checks against `orders_silver_clean` and `orders_silver_quarantine`.

## Deploy, Run & Clean Up (Declarative Automation Bundles)

The bundle deploys the Serverless pipeline and a runner job. The job seeds sample data, runs the pipeline, then runs verification notebooks `01`–`16` in parallel after the pipeline finishes.

```bash
# Validate, deploy and run the whole job (seed -> pipeline -> notebooks 01–16)
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run lakeflow_ldp_getting_started_runner -t dev

# Optional: run the pytest suite in CI against the pipeline
databricks pipelines test lakeflow_ldp_master_pipeline --target ci --timeout 45m --junit-xml test-results.xml

# Clean up the demo schema when finished: open and run 99_cleanup.py (drops the schema CASCADE)
```

Use `--profile <name>` on each command to target a specific Databricks CLI profile.
