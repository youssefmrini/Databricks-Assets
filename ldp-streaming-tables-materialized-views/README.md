# Lakeflow Spark Declarative Pipelines Streaming Tables and Materialized Views on Databricks: Count each landed file once

Engineers loading an online shop's JSON orders need reliable revenue totals. Repeated batch loads double-count files, while streaming joins keep stale product categories.

## Why it's a game changer

| Before | With streaming tables and materialized views |
|---|---|
| Repeating a batch INSERT doubles revenue | A normal pipeline update skips processed files |
| A streaming join keeps old categories | A materialized view reflects dimension changes on refresh |
| A full reload of the totals on every run | The event log shows how each refresh was done, often incrementally |

```sql
CREATE OR REFRESH STREAMING TABLE orders_bronze
COMMENT 'Orders ingested from immutable JSON files'
AS SELECT order_id, product_id, quantity,
  regexp_extract(_metadata.file_path, 'batch_[0-9]+', 0) AS source_batch
FROM STREAM read_files(:landing_path, format => 'json',
  schema => 'order_id BIGINT, product_id BIGINT, quantity BIGINT');
```

## Enable the feature

Nothing to enable: the bundle configures Unity Catalog and an Advanced-edition serverless pipeline. [Classic compute](https://docs.databricks.com/aws/en/ldp/concepts/materialized-views) runs unchanged code but fully recomputes materialized views every update. Check **Pipeline → Settings → Compute → Serverless**. Cleanup leaves settings unchanged.

## Get started

You need Python 3, the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install), and permission to create jobs/pipelines. Use the same identity for notebooks and pipeline updates to read event logs. Privileges: `USE CATALOG`, `CREATE SCHEMA`; `USE SCHEMA`, `CREATE TABLE`, `CREATE MATERIALIZED VIEW`, `CREATE VOLUME` (owning your created schema covers schema-level privileges); object read/write access, including `READ VOLUME` and `WRITE VOLUME`.

```bash
databricks auth login
export BUNDLE_VAR_catalog=<your_catalog>   # default: youssef_demo
./demo.sh up
```

Override `BUNDLE_VAR_schema` when sharing; default: `ldp_streaming_tables_materialized_views`. To rerun one notebook, set its `pipeline_id` widget to the ID in the deployed pipeline's page.

Run the notebooks to prevent duplicate loads and understand refresh behavior:

| Notebook | Outcome |
|---|---|
| [00_setup](src/00_setup.py) | Create the schema, volume, and products table |
| [01_generate_data](src/01_generate_data.py) | Reset four products; land 100 synthetic orders |
| [02_quickstart](src/02_quickstart.py) | Duplicate batch loads versus checkpointed ingestion |
| [03_deep_dive](src/03_deep_dive.py) | Refresh evidence, changed categories, write rejection, source retention |

`./demo.sh test` runs [verification](src/04_verify.py) twice, checking counts, revenue, and zero streaming output without new files.

Each batch has 100 orders. The inner join drops one unknown product, leaving 99 priced orders and 7,250 revenue; `SUM` ignores the NULL amount on another order. Goods contributes 50 orders / 1,250; supplies contributes 49 / 6,000. Batch two brings bronze / priced / MV order counts to 200 / 198 / 198 and revenue to 14,500. The MV count sums `order_count`, not category rows.

## Know before you ship

- Each file is counted once, not each order. An order sent again in a new file is counted again. Use [AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc) with a key when the source can resend rows. The unknown product is dropped without a warning here: add an [expectation](https://docs.databricks.com/aws/en/ldp/expectations) to surface it.
- [Streaming joins do not recompute](https://docs.databricks.com/aws/en/ldp/concepts/streaming-tables) old rows when dimensions change.
- A [full refresh](https://docs.databricks.com/aws/en/ldp/updates) only replays existing files. Set table property `pipelines.reset.allowed = false` on `orders_bronze` in production.

## Clean up

```bash
./demo.sh clean
```

Drops only the marked demo schema, then removes bundle-managed jobs, pipeline, and workspace files. Never clean during an active pipeline update.

## Documentation

- [Load files in pipelines](https://docs.databricks.com/aws/en/ldp/load)
- [Materialized views](https://docs.databricks.com/aws/en/ldp/concepts/materialized-views)
- [Pipeline event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs)
