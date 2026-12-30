# Lakeflow Designer — Sort SQL Expressions & Instant Parameters Showcase DAB

Companion Databricks Asset Bundle (DAB) and Serverless showcase notebook for the NextGenLakehouse short video covering the **December 29, 2026 Lakeflow Designer updates**.

## What This Demo Covers
- **Sort SQL expressions:** Sort directly by SQL expressions (`ORDER BY length(customer_name) DESC`, `CASE` priority expressions) without extra intermediate columns.
- **All N columns ordering:** Deterministic full-row sorting across all schema columns.
- **Instant parameterized transforms:** Parameter binding (`:min_amt`, `:region`) with Databricks widgets and Spark SQL `args` matching Lakeflow Designer's instant parameter refresh.
- **100% synthetic data & Serverless compute:** Runs cleanly out of the box with zero secrets.

## Official Documentation
- [Lakeflow Designer Sort Operator](https://docs.databricks.com/aws/en/designer/built-in-operators#sort)
- [Lakeflow Designer Parameters](https://docs.databricks.com/aws/en/designer/parameters#define)
- [Lakeflow Designer Production Pipelines](https://docs.databricks.com/aws/en/designer/production)

## Quickstart (Databricks Asset Bundles)
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev --var="catalog=<your_catalog>" --var="schema=lakeflow_sort_params_demo"
databricks bundle run lakeflow_designer_sort_params_demo -t dev --var="catalog=<your_catalog>" --var="schema=lakeflow_sort_params_demo"
```
