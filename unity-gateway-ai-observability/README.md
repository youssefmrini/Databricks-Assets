# Unity Gateway — Complete Feature Showcase (Models, Routing, Limits, Guardrails, FinOps, MCP & Coding Agents)

Evergreen Declarative Automation Bundle (DAB) & Serverless showcase covering **all core features of [Unity Gateway](https://docs.databricks.com/aws/en/unity-gateway/)** inside `youssef_demo.unity_gateway_ai_observability`.

The showcase is organized as **paired deep dives**: each feature notebook combines two related capabilities of the same product into one runnable use case.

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
| **08** | [`08_external_providers_uc_secrets_discounts.py`](08_external_providers_uc_secrets_discounts.py) | External providers (OpenAI, Azure OpenAI, Anthropic, Bedrock & Bedrock Mantle, Microsoft Foundry, Gemini Enterprise, Custom HTTP), 8 auth modes, UC secret rotation, provider price multipliers. Writes `provider_discount_savings`. | [External models](https://docs.databricks.com/aws/en/generative-ai/external-models/) |
| **09** | [`09_builtin_custom_external_guardrails.py`](09_builtin_custom_external_guardrails.py) | Built-in guardrails (`system.ai.block_unsafe_content`, `block_jailbreak`, `block_hallucination`, `detect_sensitive_data`), custom `ug_custom_policy_check(event VARIANT)` UDF, `POLICY_TYPE_SERVICE` payloads, partner guardrails over UC HTTP connections. Writes `guardrail_policy_verdicts`. | [Service Policies](https://docs.databricks.com/aws/en/data-governance/unity-catalog/service-policies/) |
| **10** | [`10_budgets_spend_controls_chargeback_tags.py`](10_budgets_spend_controls_chargeback_tags.py) | AI Spend Controls (shared monthly and daily per-user budgets, WARN and HARD_BLOCK), service tags, request tags, per-request `usage_context` chargeback, `system.ai_gateway.cost` and `external_model_spend` probes. Writes `gateway_budget_chargeback`. | [Usage Tracking](https://docs.databricks.com/aws/en/ai-gateway/usage-tracking) |
| **11** | [`11_inference_tables_unified_traces_insights.py`](11_inference_tables_unified_traces_insights.py) | Payload logging via inference tables (`request_id`, `invocation_id`, `request_tags`, `time_to_first_byte_ms`, `latency_ms`, `sampling_fraction`), TTFB p95, 1/7/30-day waste patterns, unified traces, Genie follow-ups. Writes `demo_gateway_inference_logs`. | [Inference Tables](https://docs.databricks.com/aws/en/machine-learning/model-serving/inference-tables) |
| **12** | [`12_external_mcp_suspend_killswitch_audit.py`](12_external_mcp_suspend_killswitch_audit.py) | External & managed MCP servers (`DatabricksMCPClient`, per-user OAuth, ASK elicitation), suspend/resume kill-switch (`PATCH .../mcp-services/<c>.<s>.<n>?update_mask=suspended`), `system.access.audit` human vs agent callers. Writes `mcp_killswitch_audit`. | [Govern MCP](https://docs.databricks.com/aws/en/ai-gateway/govern-mcp-service) |
| **13** | [`13_skills_registry_smart_router_ug_cli.py`](13_skills_registry_smart_router_ug_cli.py) | Skills registry (`ug skills add`, `/ai-gateway/skills/?schema=`), Smart Router for Claude Code and Codex (`--enable-smart-routing`, `/smart-router usage|logs`), subagent cost simulation. Writes `smart_router_savings`. | [Coding Agents (`ug`)](https://docs.databricks.com/aws/en/ai-gateway/coding-agent-quickstart) |
| **14** | [`14_abac_grant_policies_model_services.py`](14_abac_grant_policies_model_services.py) | ABAC `GRANT EXECUTE FOR MODELS` policies with `has_tag_value(...)`, `REVOKE EXECUTE ON SCHEMA system.ai`, `SHOW EFFECTIVE POLICIES`, custom model services (10 primaries, 5 fallbacks, provisioned throughput, `ai_query`). Writes `abac_model_access_matrix`. | [Unity Catalog ABAC](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/) |
| **99** | [`99_cleanup.py`](99_cleanup.py) | Safely drops all demo tables & removes `youssef_demo.unity_gateway_ai_observability`. | — |

## Paired Deep Dives

| Notebook | Product area | Feature A | Feature B |
|---|---|---|---|
| **08** | External models | External model providers, 8 auth modes | UC secret credentials & provider price multipliers |
| **09** | Guardrails | Built-in guardrails (`system.ai.*`) | Custom `(event VARIANT)` UDF & external partner guardrails |
| **10** | Spend controls | Shared monthly & daily per-user budgets (WARN, HARD_BLOCK) | Service tags, request tags & per-request `usage_context` chargeback |
| **11** | Observability | Inference tables (payload logging, TTFB) | Unified traces & AI Gateway Insights (waste, MCP errors) |
| **12** | MCP | External & managed MCP servers, per-user OAuth | Suspend/resume kill-switch & `system.access.audit` |
| **13** | Coding agents | Skills registry (`ug skills`) | Smart Router (`--enable-smart-routing`, `/smart-router`) |
| **14** | Model access | ABAC `GRANT` policies on models | Custom model services (primaries, fallbacks, throughput) |

## Step-by-Step Deployment & Cleanup

Run against the target workspace profile. All 15 notebooks run in parallel after `generate_fake_data`, except `module_06_usage_cost_sql`, which waits for `run_showcase`.

```bash
cd unity-gateway-ai-observability
databricks bundle validate --profile <your-profile>
databricks bundle deploy --profile <your-profile>
databricks bundle run unity_gateway_ai_observability_demo --profile <your-profile>
# Tear down demo schema when finished:
databricks bundle run cleanup_demo --profile <your-profile>
```

Notes:
- The ABAC notebook (`14`) runs in dry-run mode by default. Set the `apply_abac` widget to `true` only when you want the `CREATE POLICY` statements applied.
- The guardrail notebook (`09`) and the MCP notebook (`12`) fall back gracefully when a feature or system table is not available in the workspace.
- Notebooks `10` and `11` probe system tables and report what is visible.

## Release Updates (Evergreen Feature Folder)
| Date | Update |
|---|---|
| **2026-12-30** | Consolidated Unity Gateway Usage/Cost, Smart Router, Anthropic Messages API, and Unified OTEL Traces into one evergreen showcase + `99_cleanup.py`. |
| **2027-01-01** | Added full feature notebooks `02`–`07` covering Unified Endpoints, Traffic Splitting/Fallbacks, QPM/TPM Rate Limits, Service Policies & PII Masking, `system.ai_gateway.*` FinOps SQL, and MCP/Coding Agent (`ug` CLI) governance. |
| **2027-01-01** | Added paired deep-dive notebooks `08`–`14`: external providers & UC secrets, built-in and custom guardrails, budgets & chargeback tags, inference tables & unified traces, MCP kill-switch & audit, skills registry & Smart Router, and ABAC model access. |
