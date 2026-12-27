# Zerobus Ingest Persistent Streams (Beta) — DevRel Showcase

Hands-on Databricks notebook demonstrating **exactly-once direct streaming ingestion** with **Zerobus Ingest persistent streams (Beta)** in **Lakeflow Connect** — straight into Unity Catalog managed Delta tables with **zero message broker** and **zero custom deduplication jobs**.

## What This Notebook Covers

1. **Fake Catalog & Synthetic Table Setup** — Creates a parameterized demo Unity Catalog catalog (`demo_zerobus_persistent_streams`), schema (`quickstart`), managed Delta table (`air_quality`), and a durable stream-ID checkpoint table (`stream_checkpoints`).
2. **Unity Catalog Service Principal Grants** — Exact `GRANT USE CATALOG`, `GRANT USE SCHEMA`, and `GRANT MODIFY, SELECT ON TABLE` SQL statements (with OAuth + `Workspace access` entitlement).
3. **Synthetic IoT Air-Quality Dataset** — Generates 25 realistic synthetic sensor events (`sensor-01`..`sensor-05`, zero real PII).
4. **Persistent Stream Build & Durable `stream_id`** — Builds the gRPC stream via `sdk.persistent_stream_builder()`, persists `stream.stream_id` before sending record `0`, ingests sequential offsets (`0, 1, 2...`), flushes, and closes cleanly with `try / finally`.
5. **Simulated Disconnect & Exactly-Once Resume** — Reopens the stream with `builder.resume(saved_id)`, reads `stream.resume_watermark`, and replays strictly from `watermark + 1`.
6. **Delta Verification** — Confirms exact row counts (`COUNT(*) == COUNT(DISTINCT ...)`) and inspects `DESCRIBE HISTORY`.

## Prerequisites

- Workspace admin enables the **`Zerobus Ingest Exactly Once Delivery`** preview on the Previews page.
- Unity Catalog enabled workspace (serverless or DBR with Python `databricks-zerobus-ingest-sdk>=1.11.0`; also supported over gRPC in Rust `2.12.0+` with `eos` Cargo feature, Java `1.10.0+`, and Go `1.9.0+`).
- A Databricks service principal with **Workspace access**, OAuth client credentials stored in Databricks Secrets (`zerobus` scope), and the Unity Catalog privileges shown in Step 2.

## Official Documentation

- [December 2026 Product Release Notes — Zerobus Ingest persistent streams (Beta)](https://docs.databricks.com/aws/en/release-notes/product/2026/december#zerobus-ingest-persistent-streams-are-in-beta)
- [Persistent streams — Zerobus Ingest (Databricks Docs)](https://docs.databricks.com/aws/en/ingestion/zerobus-persistent-streams)

---

*More Databricks deep dives & technical shorts at [nextgenlakehouse.com](https://nextgenlakehouse.com/) and [@nextgenlakehouse](https://www.youtube.com/@nextgenlakehouse).*
