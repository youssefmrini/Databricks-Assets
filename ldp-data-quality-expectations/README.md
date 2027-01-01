# Lakeflow Spark Declarative Pipelines Expectations on Databricks: trust order revenue

A data engineer at an online shop needs an order revenue table people can trust, but a mobile release sends NULL amounts, negative amounts, and missing customer IDs. Expectations measure, drop, or reject those records on the Databricks Data + AI Platform.

## Why it's a game changer

| Before | With expectations |
|---|---|
| Revenue silently includes broken orders | Warn retains evidence and counts rule failures |
| Handwritten rejection filters lose the reason | Quarantine (retaining rejected rows) preserves each row and its failed rules |
| A bad batch can reach a strict table | Fail rolls back that flow's update |

```sql
CREATE OR REFRESH STREAMING TABLE orders_clean (
  CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION DROP ROW
)
COMMENT 'Revenue input with positive amounts'
AS SELECT * FROM STREAM(raw_orders);
```

## Enable the feature

Nothing to enable. The [expectations page](https://docs.databricks.com/aws/en/ldp/expectations) carries no preview label. Nothing to undo. [Serverless uses Advanced edition; classic compute needs Advanced for expectations](https://docs.databricks.com/aws/en/ldp/configure-pipeline#editions).

## Get started

Requirements: Python 3, the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install), serverless notebook jobs and pipelines, [accepted serverless terms and a serverless-supported region](https://docs.databricks.com/aws/en/ldp/serverless), and an existing Unity Catalog catalog. Your identity needs USE CATALOG and CREATE SCHEMA on that catalog; the demo creates and owns its schema. In an existing schema, a pipeline needs USE SCHEMA and CREATE TABLE. Setup checks the ownership marker before writes; use a dedicated schema.

```bash
databricks auth login
export DATABRICKS_CONFIG_PROFILE=<profile>   # the one you logged in with
export BUNDLE_VAR_catalog=<your_catalog>  # default: youssef_demo
export BUNDLE_VAR_schema=<your_schema>    # default: ldp_data_quality_expectations
./demo.sh up
```

| Notebook | You learn |
|---|---|
| [Setup](src/00_setup.py) | Create the marked schema and raw table |
| [Data](src/01_generate_data.py) | Reset 1,000 deterministic synthetic orders; 40 are bad |
| [Quickstart](src/02_quickstart.py) | Compare warn's 1,000 rows with drop's 960 and inspect metrics |
| [Deep dive](src/03_deep_dive.py) | Distinguish 45 failures from 40 rows, quarantine NULLs, fail, repair, replay |

`./demo.sh test` deploys, runs twice, and cleans up. [Verification](src/04_verify.py) asserts counts, rule metrics, partition completeness, rollback, and incremental repair including a zero-amount boundary case. Pipeline notebooks reset their own input and full-refresh first; run them sequentially against one schema.

Corrections come from `order_corrections`, not guesses. Anti joining `raw_orders` on corrected values prevents duplicate repairs before the incremental update.

## Know before you ship

- NULL results fail expectations; comparison-based quarantine flags need `coalesce`. The [documented IS NOT NULL pattern](https://docs.databricks.com/aws/en/ldp/expectation-patterns#quarantine-invalid-data) itself is NULL-safe.
- In triggered mode, FAIL UPDATE stops only its flow. Gate downstream work with a separate pipeline and a dependent job task: [orchestration pattern](https://docs.databricks.com/aws/en/ldp/expectation-patterns#validation-control-flow). Observed live: an expectation failure in an update started by a job or the API is retried automatically; this demo's gate sets `pipelines.numUpdateRetryAttempts` to `0`: [pipeline properties](https://docs.databricks.com/aws/en/ldp/properties).
- Expectations do not support AUTO CDC FROM SNAPSHOT or REPLACE WHERE targets: [limitations](https://docs.databricks.com/aws/en/ldp/expectations#expectation-limitations).

In production, run incrementally (the demo full-refreshes only to reset itself) and alert on failed-record counts in the event log.

## Clean up

Keep the same `BUNDLE_VAR_` values exported as for `up`.

```bash
./demo.sh clean
```

Drops only the marked demo schema, then destroys bundle-managed jobs, pipelines, and workspace files. Published event logs live inside that schema.

## Documentation

- [Expectation actions and syntax](https://docs.databricks.com/aws/en/ldp/expectations)
- [Advanced patterns](https://docs.databricks.com/aws/en/ldp/expectation-patterns)
- [Event-log quality metrics](https://docs.databricks.com/aws/en/ldp/monitor-event-logs#data-quality-metrics)
