# Databricks Assets

Canonical open-source Databricks notebooks, SQL scripts, AI/BI dashboards, and demos by
**[Youssef Mrini](https://www.youssefmrini.tech/)**, Senior Developer Advocate at Databricks
and creator of **[NextGenLakehouse](https://www.nextgenlakehouse.com/)**.

This repository is the code companion for both public hubs:

- Learning hub: [nextgenlakehouse.com](https://www.nextgenlakehouse.com/)
- Personal DevRel site: [youssefmrini.tech](https://www.youssefmrini.tech/)
- Source: [github.com/youssefmrini/databricks-assets](https://github.com/youssefmrini/databricks-assets)

Assets are organized into topical folders — each folder has its own README describing every file.

## Structure

| Folder | What's inside |
|--------|---------------|
| [`Delta-Lake/`](Delta-Lake/) | Delta Lake storage features — liquid clustering, deletion vectors, column mapping, identity columns, variant type, type widening, cloning, UniForm, and Iceberg comparisons. Includes [`features/`](Delta-Lake/features/) deep-dives. |
| [`Apache-Iceberg/`](Apache-Iceberg/) | Apache Iceberg V3 demos — lifecycle, Variant on Iceberg, liquid clustering, UniForm V3, row-level concurrency, managed Iceberg tables. |
| [`Dashboards/`](Dashboards/) | Importable AI/BI (Lakeview) dashboards for account usage, governance, Genie cost, and jobs. |
| [`embed-dashboard-aibi/`](embed-dashboard-aibi/) | Reference app for embedding Databricks AI/BI dashboards for external users with Service Principal OAuth and user-scoped tokens. |
| [`SQL/`](SQL/) | Databricks SQL — SQL scripting, warehouse optimization, AI functions, system-table cost/audit analysis, connectors, Genie setup. |
| [`demo-devrel/`](demo-devrel/) | DevRel video demos built on fictional Nimbus payments data — [`ai-functions-devpulse/`](demo-devrel/ai-functions-devpulse/) (Databricks AI Functions end to end: config, data generator, pipeline) and [`ip-functions-netsentinel/`](demo-devrel/ip-functions-netsentinel/) (Databricks IP functions for API security: data generator and end-to-end demos), and [`tag-propagation/`](demo-devrel/tag-propagation/) (Unity Catalog ABAC tag propagation quickstart). |
| [`deprecated/`](deprecated/) | Older assets kept for reference — data engineering, DLT/streaming, ML/MLOps, governance, and miscellaneous demos. |

## Usage

- **Notebooks** (`.py`, `.sql`, `.ipynb`) are Databricks notebooks — import them into a
  workspace via *Workspace → Import*, or clone this repo through Databricks Repos.
- **Dashboards** (`.lvdash.json`) import via the AI/BI Dashboards UI. Many depend on Unity
  Catalog system tables; enable them with
  [`deprecated/Governance/enable_system_tables.py`](deprecated/Governance/enable_system_tables.py).
- Notebooks generally parameterize `catalog` / `schema`; update those to your own before running.

---

*Repository: [youssefmrini/databricks-assets](https://github.com/youssefmrini/databricks-assets)*

*Guides and videos: [nextgenlakehouse.com](https://www.nextgenlakehouse.com/) · [youssefmrini.tech](https://www.youssefmrini.tech/) · [@nextgenlakehouse](https://www.youtube.com/@nextgenlakehouse).*

## Repository details

- **GitHub:** `youssefmrini/databricks-assets`
- **Visibility:** Public
- **Status:** Active collection of notebooks, SQL, and AI/BI dashboards.
- **Related:**
  - NextGenLakehouse: https://www.nextgenlakehouse.com/
  - Personal site: https://www.youssefmrini.tech/
  - Open Lakehouse references: https://github.com/youssefmrini/open-lakehouse
  - YouTube companion repo: https://github.com/youssefmrini/nextgenlakehouse
  - AI/BI embedding demo: ./embed-dashboard-aibi/
