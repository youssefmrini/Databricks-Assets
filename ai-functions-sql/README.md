# Databricks AI Functions in SQL (`ai_classify`, `ai_forecast`, `ai_parse_document` & FinOps Cost SQL)

Evergreen Databricks Asset Bundle (DAB) & Serverless showcase demonstrating SQL-native AI Functions (`ai_classify`, `ai_analyze_sentiment`, `ai_forecast`, `ai_parse_document`) plus FinOps cost attribution via `system.billing.usage`.

## Repository Files
| File | Purpose |
|---|---|
| [`01_ai_functions_data_generator.py`](01_ai_functions_data_generator.py) | Generates synthetic support tickets & 60-day KPI time series in `youssef_demo.ai_functions_sql`. |
| [`Databricks AI Functions in SQL.py`](Databricks%20AI%20Functions%20in%20SQL.py) | Runs SQL AI classification/sentiment into `tickets_enriched_ai` and queries AI Function DBU usage. |
| [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo tables & removes `youssef_demo.ai_functions_sql`. |

## Quickstart & Cleanup
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run ai_functions_sql_demo -t dev
databricks bundle run cleanup_demo -t dev
```

## Official Documentation
- [AI Functions on Databricks](https://docs.databricks.com/aws/en/large-language-models/ai-functions)

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Consolidated AI Functions SQL, `ai_forecast`, `ai_top_drivers`, `ai_parse_document`, and AI usage cost tracking into one evergreen showcase + `99_cleanup.py`. |
