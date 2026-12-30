# Unity Gateway — AI Governance, Smart Router, Cost Budgets & Unified OTEL Traces

Evergreen Databricks Asset Bundle (DAB) & Serverless showcase demonstrating unified OpenTelemetry trace analytics, real-time LLM cost/budget attribution, PII guardrail tracking, and smart-router latency monitoring.

## Repository Files
| File | Purpose |
|---|---|
| [`01_ai_gateway_traces_generator.py`](01_ai_gateway_traces_generator.py) | Generates synthetic Unity Gateway OTEL LLM traces in `youssef_demo.unity_gateway_ai_observability`. |
| [`Unity Gateway Usage Budgets & OTEL Traces.py`](Unity%20Gateway%20Usage%20Budgets%20%26%20OTEL%20Traces.py) | Computes token cost budgets, PII guardrail block counts, and p95 latency into `gateway_cost_budget_report`. |
| [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo tables & removes `youssef_demo.unity_gateway_ai_observability`. |

## Quickstart & Cleanup
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run unity_gateway_ai_observability_demo -t dev
databricks bundle run cleanup_demo -t dev
```

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Consolidated Unity Gateway Usage/Cost, Smart Router, Anthropic Messages API, and Unified OTEL Traces into one evergreen showcase + `99_cleanup.py`. |
