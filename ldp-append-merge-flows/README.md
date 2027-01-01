# Lakeflow Spark Declarative Pipelines Flows and Sinks on Databricks: add regions without replaying deliveries

A retailer's analysts need every region's orders in one table, and a partner needs each order once. Adding a region to a streaming UNION breaks its checkpoint. The full refresh that repairs it resends old orders.

A flow is a query that loads a target and keeps its own checkpoint (its position in the source); a sink is a target outside the pipeline.

## Why it's a game changer

| Before | With Lakeflow Spark Declarative Pipelines Flows and Sinks |
|---|---|
| Adding a region to a streaming UNION fails on its checkpoint | Add one append flow; existing flows keep their checkpoints |
| The full refresh that repairs it resends 200 old orders to the partner | No full refresh, no resend |
| A separate one-off job for history | A ONCE flow in the same pipeline, run once |

```python
from pyspark import pipelines as dp
dp.create_streaming_table("orders", comment="All regional orders")
@dp.append_flow(target="orders", name="from_apac")
def from_apac():
    """Keep APAC's checkpoint independent of the other regions."""
    return spark.readStream.table("orders_apac")
```

## Enable the feature

Nothing to enable. Sinks are generally available since May 15, 2026 ([release note](https://docs.databricks.com/aws/en/release-notes/product/2026/may)). Append flows and `ONCE` backfills carry no preview label in the docs. See [append flows](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow) and [sinks](https://docs.databricks.com/aws/en/ldp/concepts/sinks).

## Get started

You need:
- The [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) and Python 3.
- Serverless compute, serverless pipelines available in the workspace, and permission to create jobs and pipelines.
- An existing Unity Catalog catalog with `USE CATALOG` and `CREATE SCHEMA` privileges.

[Sinks are Python only](https://docs.databricks.com/aws/en/ldp/concepts/sinks#limitations). This demo uses Delta tables.

```bash
databricks auth login
export BUNDLE_VAR_catalog=<your_catalog>
./demo.sh up
```

Defaults: catalog `youssef_demo`, schema `ldp_append_merge_flows`. Sharing a workspace? Use `export BUNDLE_VAR_schema=<your_schema>`. `up` takes about 10 minutes.

Then open the notebooks in order. Changed the catalog or schema? Set the `catalog` and `schema` widgets at the top of each notebook to the same values, because `BUNDLE_VAR_*` only reaches the job.

| File | Purpose |
|---|---|
| [00_setup](src/00_setup.py) | Owned schema, empty tables |
| [01_generate_data](src/01_generate_data.py) | 300 live + 500 historical synthetic orders |
| [02_quickstart](src/02_quickstart.py) | APAC succeeds with flows; UNION repair resends 200 |
| [03_deep_dive](src/03_deep_dive.py) | ONCE, late rows, renames, blocked reset, consumer deduplication |
| [04_verify](src/04_verify.py) | Behavior assertions: row counts and distinct keys |
| [src/pipelines](src/pipelines) | Two plain Python pipeline sources |
| [pipeline_runner](src/pipeline_runner.py) | Parallel SDK updates; exact expected-error matching |

`./demo.sh test` deploys, runs twice, and cleans up with [behavior assertions](src/04_verify.py). Notebooks drop pipeline tables and reset inputs. Rerun only after setup, one notebook at a time per schema.

## Know before you ship

- A [full refresh](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-sink) restarts the flow writing to the sink, appending everything again without clearing the sink. This demo measured that even with [`pipelines.reset.allowed=false`](https://docs.databricks.com/aws/en/ldp/properties#table-properties) blocking table reset. Make the consumer idempotent: deduplicate or MERGE on `order_id`.
- [A renamed flow replays its source](https://docs.databricks.com/aws/en/ldp/flow-examples#separate-flow).
- [ONCE runs again on full refresh and ignores rows added later](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow).

## Clean up

```bash
./demo.sh clean
```

Drops only the marked demo schema, then destroys bundle jobs, pipelines, and workspace files. The script refuses schemas not created by you with this demo.

## Documentation

- [Flow examples](https://docs.databricks.com/aws/en/ldp/flow-examples), [backfills](https://docs.databricks.com/aws/en/ldp/flows-backfill), [full refresh](https://docs.databricks.com/aws/en/ldp/full-refresh-st).
- A table with [MERGE flows](https://docs.databricks.com/aws/en/ldp/flows-merge) cannot also have append flows.
