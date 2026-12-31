# Unity Gateway — Complete Feature Showcase (Models, Routing, Rate Limits, Guardrails, FinOps & Coding Agents)

Evergreen Declarative Automation Bundle (DAB) & Serverless showcase covering **all core features of [Unity Gateway](https://docs.databricks.com/aws/en/unity-gateway/)** inside `youssef_demo.unity_gateway_ai_observability`.

## Repository Files & Feature Modules

| # | File | Unity Gateway Features Covered | Official Docs |
|---|---|---|---|
| **01** | [`01_ai_gateway_traces_generator.py`](01_ai_gateway_traces_generator.py) | Generates synthetic Unity Gateway OTEL LLM traces & spend telemetry. | [Unity Gateway](https://docs.databricks.com/aws/en/unity-gateway/) |
| **Core** | [`Unity Gateway Usage Budgets & OTEL Traces.py`](Unity%20Gateway%20Usage%20Budgets%20%26%20OTEL%20Traces.py) | Computes token cost budgets, PII guardrail block counts, and p95 latency into `gateway_cost_budget_report`. | [Usage & Budgets](https://docs.databricks.com/aws/en/ai-gateway/usage-tracking) |
| **02** | [`02_unified_endpoints_openai_anthropic_mcp.py`](02_unified_endpoints_openai_anthropic_mcp.py) | Unified `/ai-gateway/mlflow/v1`, `/anthropic/v1/messages`, `/mcp-services/`, and `/skills/` endpoints. | [Concepts](https://docs.databricks.com/aws/en/unity-gateway/concepts) |
| **03** | [`03_traffic_splitting_affinity_fallbacks.py`](03_traffic_splitting_affinity_fallbacks.py) | Weighted traffic splits (sum=100%), automatic session affinity, `429`/`5xx` fallbacks & Smart Defaults. | [Traffic Splitting](https://docs.databricks.com/aws/en/ai-gateway/configure-traffic-splitting) |
| **04** | [`04_rate_limits_qpm_tpm_backoff.py`](04_rate_limits_qpm_tpm_backoff.py) | Multi-scope QPM & TPM limits (Service, User Default, Group, Individual User/SP) + HTTP 429 backoff. | [Rate Limits](https://docs.databricks.com/aws/en/ai-gateway/rate-limits) |
| **05** | [`05_guardrails_pii_service_policies.py`](05_guardrails_pii_service_policies.py) | `POLICY_TYPE_SERVICE`, `system.ai.detect_sensitive_data` PII masking, `ALLOW`/`DENY`/`ASK` MCP approval. | [Service Policies](https://docs.databricks.com/aws/en/data-governance/unity-catalog/service-policies/) |
| **06** | [`06_usage_cost_system_tables_finops.py`](06_usage_cost_system_tables_finops.py) | Live SQL on `system.ai_gateway.usage`, `system.ai_gateway.cost`, and `request_tags['project']` FinOps. | [Cost Table](https://docs.databricks.com/aws/en/ai-gateway/cost-table) |
| **07** | [`07_governance_mcp_allowlist_ug_cli.py`](07_governance_mcp_allowlist_ug_cli.py) | UC `EXECUTE`/`MANAGE` ACLs, MCP tool prefix allowlists (`get_*`), and `ug` CLI onboarding. | [Coding Agents (`ug`)](https://docs.databricks.com/aws/en/ai-gateway/coding-agent-quickstart) |
| **99** | [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo tables & removes `youssef_demo.unity_gateway_ai_observability`. | — |

## Step-by-Step Deployment & Cleanup

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run unity_gateway_ai_observability_demo -t dev
# Tear down demo schema when finished:
databricks bundle run cleanup_demo -t dev
```

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Consolidated Unity Gateway Usage/Cost, Smart Router, Anthropic Messages API, and Unified OTEL Traces into one evergreen showcase + `99_cleanup.py`. |
| **2027-01-01** | Added full feature notebooks `02`–`07` covering Unified Endpoints, Traffic Splitting/Fallbacks, QPM/TPM Rate Limits, Service Policies & PII Masking, `system.ai_gateway.*` FinOps SQL, and MCP/Coding Agent (`ug` CLI) governance. |
