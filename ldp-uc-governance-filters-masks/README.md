# Lakeflow Spark Declarative Pipelines Unity Catalog Governance on Databricks: publish orders with regional privacy

Data platform engineers publish orders for regional analysts. Without table policies, every analyst sees every region and email address.

## Why it's a game changer

Publish one dataset without exposing every customer's details:

| Before | With Lakeflow Spark Declarative Pipelines Unity Catalog Governance |
|---|---|
| Every analyst reads every region and email | One table; each reader gets their rows |
| Policies are applied by hand after the pipeline runs | They ship in the table definition and come back if someone drops them |
| A copy per region with its own pipeline | One governed table |

```sql
CREATE OR REFRESH STREAMING TABLE orders_governed (
  order_id BIGINT, region STRING, email STRING MASK mask_email,
  amount DECIMAL(12,2)
) CLUSTER BY (region)
COMMENT 'Synthetic orders with regional access and email masking'
WITH ROW FILTER can_see_region ON (region)
AS SELECT order_id, region, email, amount FROM STREAM(orders_raw);
```

## Enable the feature

Nothing to enable. Pipeline policies are [generally available since February 5, 2026](https://docs.databricks.com/aws/en/release-notes/product/2026/february); Python's `row_filter` is Public Preview. This demo uses SQL. [Setup](src/00_setup.py) creates functions; pipelines cannot.

The audit views `information_schema.row_filters` and `column_masks` are in Public Preview; `DESCRIBE EXTENDED` shows the same policies. To undo, delete the clause from the SQL definition, then run `ALTER STREAMING TABLE ... DROP ROW FILTER` (or `ALTER COLUMN ... DROP MASK`).

## Get started

Requirements: Databricks CLI, Python 3, Unity Catalog, serverless notebooks/pipelines, and job/pipeline creation rights. Query governed tables using serverless, a SQL warehouse, or standard access compute; dedicated compute needs Databricks Runtime 15.4+. Deploy/run as one identity with `USE CATALOG` and `CREATE SCHEMA` on the catalog. Attaching functions requires `EXECUTE`, `USE SCHEMA` on their schema, and `USE CATALOG` on their catalog. Schema ownership covers the rest.

```bash
databricks auth login                      # once; named profile: export DATABRICKS_CONFIG_PROFILE=<profile>
export BUNDLE_VAR_catalog=<your_catalog>   # default: youssef_demo
./demo.sh up                               # deploys the bundle and runs it
```

Optionally set `BUNDLE_VAR_schema` to override `ldp_uc_governance_filters_masks`; choose a new schema when changing catalogs because bundle state is schema-keyed. To rerun one notebook interactively, set its `pipeline_id` widget to the ID on the deployed pipeline's page.

Compare reader access and catch unprotected outputs:

| Notebook | Outcome |
|---|---|
| [00_setup](src/00_setup.py) | Create the schema, source, mapping table, and functions |
| [01_generate_data](src/01_generate_data.py) | Reset 90 orders, including NULL region and email cases |
| [02_quickstart](src/02_quickstart.py) | Compare open, analyst, and steward reads |
| [03_deep_dive](src/03_deep_dive.py) | Audit policies, owner refreshes, downstream exposure, and clustering |

`./demo.sh test` deploys, runs twice with [assertions](src/04_verify.py), and cleans up.

## Know before you ship

- Refresh runs with the [owner's rights](https://docs.databricks.com/aws/en/ldp/unity-catalog), so limited access produces partial tables without errors. Set pipeline `run_as` to a service principal that sees every row.
- `entitlements` and `orders_open` are teaching props. In production, decide access with `is_account_group_member` or [ABAC policies](https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/); grant `SELECT` only on governed tables. Table owners can drop table-level policies; downstream tables don't inherit them.
- [Time travel, clones, and Iceberg REST access](https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/) do not work on tables with these policies.

## Clean up

```bash
./demo.sh clean
```

Drops only the marked demo schema, then removes bundle jobs, pipeline, and files.

## Documentation

- [Pipeline governance](https://docs.databricks.com/aws/en/ldp/unity-catalog)
- [Mapping-table policies](https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/manually-apply)
- [Liquid clustering](https://docs.databricks.com/aws/en/tables/clustering)
