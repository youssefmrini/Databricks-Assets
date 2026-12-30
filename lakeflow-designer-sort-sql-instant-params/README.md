# Lakeflow Designer — Sort SQL Expressions & Instant Parameters Showcase DAB

Companion Databricks Asset Bundle (DAB) and Serverless showcase notebooks for the NextGenLakehouse short video covering the **December 29, 2026 Lakeflow Designer updates**.

## Architecture & How It Works
Lakeflow Designer compiles visual pipeline operators directly into real **Databricks SQL / Spark Declarative Pipelines** code. This showcase walks through the exact SQL & parameter patterns behind the December 29, 2026 release:
1. **Sort Operator SQL Expressions:** Sort rows accept arbitrary SQL expressions (`ORDER BY length(customer_name) DESC`, `CASE` tier rankings) directly inside the Sort operator without creating extra intermediate columns.
2. **All N Columns Deterministic Ordering:** Expands all input columns into a full-row tie-break `ORDER BY` matching the Sort panel's **All N columns** option.
3. **Instant Parameterized Transforms:** Uses Databricks widgets and Spark SQL named parameter binding (`:min_amt`, `:region`) mirroring Lakeflow Designer's instant parameter apply & auto-refresh preview.

## Repository Files

| File | Purpose |
|---|---|
| [`01_retail_orders_data_generator.py`](01_retail_orders_data_generator.py) | Generates synthetic customer orders Delta table `raw_orders` inside `youssef_demo.lakeflow_designer_sort_sql_instant_params` (zero real PII). |
| [`Lakeflow Designer Sort SQL & Instant Parameters.py`](Lakeflow%20Designer%20Sort%20SQL%20%26%20Instant%20Parameters.py) | Runs SQL expression sorting (`length(customer_name)` + `CASE` priority), All N Columns deterministic ordering, instant `:param` filtering, and materializes `curated_sorted_orders` with assertions. |
| [`99_cleanup.py`](99_cleanup.py) | Dedicated cleanup notebook — safely drops `curated_sorted_orders`, `raw_orders`, and removes the feature schema (`DROP SCHEMA IF EXISTS ... CASCADE`). Refuses to drop `default` or system schemas. |
| [`databricks.yml`](databricks.yml) & [`resources/lakeflow_designer_sort_params_job.yml`](resources/lakeflow_designer_sort_params_job.yml) | Serverless **Databricks Asset Bundle (DAB)** orchestrating `generate_retail_orders_data` → `run_lakeflow_designer_showcase` plus a 1-command `cleanup_demo` job. |

## Quickstart (Databricks Asset Bundles)

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run lakeflow_designer_sort_params_demo -t dev
```

Override parameters at runtime if desired: `--var="min_order_amount=250" --var="region_filter=ALL"`.

## Cleanup (Drop All Tables & Schema Built by This Demo)

```bash
databricks bundle run cleanup_demo -t dev
```

Or run `99_cleanup.py` directly in Databricks (`catalog=youssef_demo`, `schema=lakeflow_designer_sort_sql_instant_params`, `drop_schema=true`).

## Official Documentation
- [Lakeflow Designer Sort Operator](https://docs.databricks.com/aws/en/designer/built-in-operators#sort)
- [Lakeflow Designer Parameters](https://docs.databricks.com/aws/en/designer/parameters#define)
- [Lakeflow Designer Production Pipelines](https://docs.databricks.com/aws/en/designer/production)

## Release Updates (Evergreen Feature Folder)

| Date | Update |
|---|---|
| **2026-12-30** | Initial Lakeflow Designer Sort SQL expressions (`length(name)`, All N columns) + instant parameter showcase, synthetic retail orders generator, `99_cleanup.py`, and Serverless DAB (`youssef_demo.lakeflow_designer_sort_sql_instant_params`). |
