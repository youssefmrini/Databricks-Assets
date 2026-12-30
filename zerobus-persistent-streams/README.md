# Zerobus Ingest Persistent Streams (Beta) — DevRel Showcase & DAB

Runnable multi-notebook Databricks showcase + **Databricks Asset Bundle (DAB)** demonstrating **exactly-once direct streaming ingestion** with **Zerobus Ingest persistent streams (Beta)** in **Lakeflow Connect** — straight into Unity Catalog managed Delta tables with **zero message broker** and **zero custom deduplication jobs**.

## Repository Files

| File | Purpose |
|---|---|
| [`zerobus_01_data_generator.py`](zerobus_01_data_generator.py) | Standalone fake-data generator notebook — creates schema `youssef_demo.zerobus_persistent_streams`, target Delta tables (`air_quality`, `stream_checkpoints`), and 25 synthetic IoT sensor events (`air_quality_source_events`, zero real PII). |
| [`Zerobus Persistent Streams.py`](Zerobus%20Persistent%20Streams.py) | End-to-end feature showcase — Unity Catalog `GRANT` SQL, `sdk.persistent_stream_builder()`, durable `save_stream_id(stream.stream_id)` before record `0`, simulated mid-batch disconnect, `builder.resume(saved_id)` from `resume_watermark + 1`, and Delta duplicate verification (`total_rows == 25`, `duplicate_rows == 0`). |
| [`99_cleanup.py`](99_cleanup.py) | Dedicated cleanup notebook — safely drops all demo Delta tables (`stream_checkpoints`, `air_quality`, `air_quality_source_events`) and removes the feature schema (`DROP SCHEMA IF EXISTS ... CASCADE`). Refuses to drop `default` or system schemas. |
| [`databricks.yml`](databricks.yml) & [`resources/zerobus_showcase_job.yml`](resources/zerobus_showcase_job.yml) | Serverless **Databricks Asset Bundle (DAB)** orchestrating `generate_fake_data` → `run_zerobus_showcase` plus a 1-command `cleanup_demo` job. |

## Quickstart with Databricks Asset Bundles (DAB)

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run zerobus_persistent_streams_demo -t dev
```

## Cleanup (Drop All Tables & Schema Built by This Demo)

```bash
databricks bundle run cleanup_demo -t dev
```

Or run `99_cleanup.py` directly in Databricks with widgets `catalog=youssef_demo`, `schema=zerobus_persistent_streams`, `drop_schema=true`.

## Release Updates (Evergreen Feature Folder)

| Date | Update |
|---|---|
| **2026-12-23** | Initial Zerobus Ingest persistent streams (Beta) showcase + fake IoT sensor data generator + DAB. |
| **2026-12-30** | Added dedicated `99_cleanup.py` + `cleanup_demo` DAB job and aligned default schema to `youssef_demo.zerobus_persistent_streams`. |

On workspaces without default catalog storage, pass `--var="managed_location=s3://<your-bucket>/demo_zerobus_persistent_streams"`.

## Prerequisites for Live gRPC Ingest

- Workspace admin enables the **`Zerobus Ingest Exactly Once Delivery`** preview on the Previews page.
- Python SDK `databricks-zerobus-ingest-sdk>=1.11.0` (also available over gRPC in Rust `2.12.0+` with `eos` Cargo feature, Java `1.10.0+`, and Go `1.9.0+`).
- Service principal with **Workspace access** entitlement, OAuth credentials stored in Databricks Secrets (`zerobus` scope), and the Unity Catalog `GRANT`s shown in Step 2. *(When no secret scope is configured, the showcase notebook executes a verified deterministic watermark-recovery simulation directly on Delta Lake so every cell runs cleanly out of the box.)*

## Official Documentation

- [December 2026 Product Release Notes — Zerobus Ingest persistent streams (Beta)](https://docs.databricks.com/aws/en/release-notes/product/2026/december#zerobus-ingest-persistent-streams-are-in-beta)
- [Persistent streams — Zerobus Ingest (Databricks Docs)](https://docs.databricks.com/aws/en/ingestion/zerobus-persistent-streams)

---

*More Databricks deep dives & technical shorts at [nextgenlakehouse.com](https://nextgenlakehouse.com/) and [@nextgenlakehouse](https://www.youtube.com/@nextgenlakehouse).*
