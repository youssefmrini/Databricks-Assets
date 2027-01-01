# Lakeflow Spark Declarative Pipelines AUTO CDC on Databricks: keep current plans, repair the past

A subscriptions billing team needs each customer's current plan and their plan on a past date, but CRM events arrive out of order. [AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc) sequences those events into current-state (SCD1) and historical (SCD2) tables on the Databricks Data + AI Platform.

## Why it's a game changer

| Before | With Lakeflow Spark Declarative Pipelines AUTO CDC |
|---|---|
| Batch-local MERGE restores old plans and deleted customers | Sequence-aware SCD1 retains 50 Enterprise customers and excludes 10 deleted customers |
| Custom logic splits historical validity intervals | SCD2 inserts late Pro versions into the past without changing current plans |
| Extra column comparisons to keep region changes out of history | Exclude region from history tracking while updating its value |

```sql
CREATE FLOW customers_current_flow AS AUTO CDC INTO customers_current
FROM STREAM valid_events
KEYS (customer_id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY event_at
COLUMNS * EXCEPT (op, event_at)
STORED AS SCD TYPE 1;
```

## Enable the feature

Nothing to enable or turn off. The [feature page](https://docs.databricks.com/aws/en/ldp/cdc#requirements) lists no preview status. [Serverless pipelines need the Advanced edition](https://docs.databricks.com/aws/en/ldp/serverless), which is the default and is set in [resources/pipeline.yml](resources/pipeline.yml). On classic compute AUTO CDC also runs on Pro, but this demo's expectation needs Advanced.

## Get started

You need the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install), Python 3, serverless notebook and pipeline compute, permission to create jobs/pipelines, and an existing Unity Catalog catalog. Required [privileges](https://docs.databricks.com/aws/en/ldp/unity-catalog#ldp-uc-requirements): `USE CATALOG`, `CREATE SCHEMA`, and `USE SCHEMA` / `CREATE TABLE` in the demo schema.

```bash
databricks auth login                      # once
export BUNDLE_VAR_catalog=<your_catalog>   # default: youssef_demo
./demo.sh up                               # deploys the bundle and runs it
```

Use a distinct schema per deployment, even across catalogs: `export BUNDLE_VAR_schema=<your_schema>`. Change locations through bundle variables and redeploy, not job-run parameter overrides.

Then open the notebooks in order:

| Notebook | You learn |
|---|---|
| [00_setup](src/00_setup.py) | Create the owned schema and two empty tables |
| [01_generate_data](src/01_generate_data.py) | Reset 200 synthetic customers and prepare 62 late events |
| [02_quickstart](src/02_quickstart.py) | Compare MERGE with arrival-order-independent SCD1 |
| [03_deep_dive](src/03_deep_dive.py) | Repair history, exclude region, replay, inspect metrics |

To rerun one notebook, use `databricks bundle run demo --only quickstart`, which fills in `pipeline_id`. In the editor, paste the pipeline's ID into that widget. Each teaching notebook resets the data; its first update uses a full refresh. Observed serverless updates took about 45 seconds each.

`./demo.sh test` deploys, runs twice, and cleans up. [Verification](src/04_verify.py) checks plans, revenue, historical intervals, deletes, malformed-event rejection, and replay stability.

## Know before you ship

- Supply [one distinct event per key per sequence value](https://docs.databricks.com/aws/en/data-engineering/what-is-cdc); NULL sequence values are unsupported. Deleted keys are kept as [tombstones](https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-apply-changes-into) for a configurable time to handle late events.
- Keep the streaming source [append-only](https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-apply-changes-into). This demo's reset overwrites it, so the next update must fully refresh.
- Target [expectations evaluate the resulting row](https://docs.databricks.com/aws/en/ldp/cdc#limitations), not incoming events. Filter malformed events in a view before the flow.

## Clean up

```bash
./demo.sh clean
```

Keep the `BUNDLE_VAR_*` values you deployed with: with a different catalog, `clean` removes the jobs and pipeline, leaves your schema behind, and still prints `Clean`. Rerun it with the right catalog to drop the schema. It refuses to touch a schema that you did not create with this demo.

## Documentation

- [AUTO CDC APIs and SCD examples](https://docs.databricks.com/aws/en/ldp/cdc)
- [AUTO CDC SQL reference](https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-apply-changes-into)
- [CDC concepts](https://docs.databricks.com/aws/en/data-engineering/what-is-cdc)
- [June 2026 release notes: `FLOW AUTO CDC` in Databricks SQL](https://docs.databricks.com/aws/en/release-notes/product/2026/june)
